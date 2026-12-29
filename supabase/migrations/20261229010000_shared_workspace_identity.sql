-- Keep the existing lifecycle row key as a physical storage locator. Existing
-- provider tags, archive keys, policy revisions and task state survive unchanged.
begin;

alter table public.sandbox_workspace_states
    add constraint sandbox_workspace_state_owner_key
    unique (deployment_id, session_id, owner_id);

create table public.sandbox_workspaces (
    workspace_id uuid primary key default gen_random_uuid(),
    deployment_id text collate "C" not null,
    owner_id text not null,
    storage_key text collate "C" not null
        check (storage_key not in ('_polyagent_policy', '_polyagent_fleet')),
    created_at timestamptz not null default now(),
    unique (deployment_id, storage_key),
    unique (deployment_id, owner_id, workspace_id),
    foreign key (deployment_id, storage_key, owner_id)
        references public.sandbox_workspace_states (deployment_id, session_id, owner_id)
);

create table public.sandbox_workspace_bindings (
    deployment_id text collate "C" not null,
    session_id text collate "C" not null
        check (session_id ~ '^[a-zA-Z0-9_-]{1,128}$'
            and session_id not in ('_polyagent_policy', '_polyagent_fleet')),
    owner_id text not null,
    workspace_id uuid not null,
    bound_at timestamptz not null default now(),
    ended_at timestamptz,
    primary key (deployment_id, session_id),
    foreign key (deployment_id, owner_id, workspace_id)
        references public.sandbox_workspaces (deployment_id, owner_id, workspace_id)
);

create index sandbox_workspace_active_bindings_idx
    on public.sandbox_workspace_bindings (deployment_id, owner_id, workspace_id)
    where ended_at is null;

alter table public.sandbox_workspaces enable row level security;
alter table public.sandbox_workspace_bindings enable row level security;
revoke all on public.sandbox_workspaces, public.sandbox_workspace_bindings
    from public, anon, authenticated, service_role;
grant select, insert on public.sandbox_workspaces, public.sandbox_workspace_bindings
    to service_role;
grant update (ended_at) on public.sandbox_workspace_bindings to service_role;

create function public.guard_sandbox_workspace_binding_close()
returns trigger language plpgsql set search_path = pg_catalog as $$
begin
    if old.ended_at is not null and new.ended_at is distinct from old.ended_at then
        raise exception 'closed workspace binding cannot be changed' using errcode = '23514';
    end if;
    return new;
end;
$$;
revoke all on function public.guard_sandbox_workspace_binding_close() from public, anon, authenticated;
grant execute on function public.guard_sandbox_workspace_binding_close() to service_role;
create trigger sandbox_workspace_binding_close_guard
    before update on public.sandbox_workspace_bindings
    for each row execute function public.guard_sandbox_workspace_binding_close();

insert into public.sandbox_workspaces (deployment_id, owner_id, storage_key)
select deployment_id, owner_id, session_id
from public.sandbox_workspace_states
where session_id not in ('_polyagent_policy', '_polyagent_fleet');

insert into public.sandbox_workspace_bindings
    (deployment_id, session_id, owner_id, workspace_id, ended_at)
select w.deployment_id, w.storage_key, w.owner_id, w.workspace_id,
    case when s.state -> 'admission_closed' = 'true'::jsonb then now() end
from public.sandbox_workspaces w
join public.sandbox_workspace_states s
  on (w.deployment_id, w.storage_key) = (s.deployment_id, s.session_id);

-- Bind and mark the workspace shared in one transaction. The state revision
-- makes in-flight lifecycle writers observe a CAS conflict instead of applying
-- a private-session release over a newly shared workspace.
create function public.bind_sandbox_workspace(
    p_deployment text, p_session text, p_owner text, p_workspace uuid, p_initial_state jsonb
)
returns table(workspace_id uuid, storage_key text)
language plpgsql set search_path = pg_catalog as $$
declare
    binding public.sandbox_workspace_bindings%rowtype;
    target public.sandbox_workspaces%rowtype;
    storage_id text;
begin
    if p_session !~ '^sess-[a-zA-Z0-9_-]{1,123}$' then
        raise exception 'invalid session identifier' using errcode = '22023';
    end if;
    perform pg_advisory_xact_lock(hashtextextended(p_deployment || ':' || p_session, 0));
    select b.* into binding from public.sandbox_workspace_bindings b
        where b.deployment_id = p_deployment and b.session_id = p_session;
    if found then
        if binding.owner_id <> p_owner or (p_workspace is not null and binding.workspace_id <> p_workspace) then
            raise exception 'binding already exists' using errcode = '23505';
        end if;
        return query select w.workspace_id, w.storage_key from public.sandbox_workspaces w
          where w.workspace_id = binding.workspace_id and w.owner_id = p_owner;
        return;
    end if;
    if p_workspace is null then
        storage_id := 'ws-' || gen_random_uuid()::text;
        insert into public.sandbox_workspace_states (deployment_id, session_id, owner_id, revision, state)
            values (p_deployment, storage_id, p_owner, 1, p_initial_state);
        insert into public.sandbox_workspaces as w (deployment_id, owner_id, storage_key)
            values (p_deployment, p_owner, storage_id)
            returning w.* into target;
    else
        select w.* into target from public.sandbox_workspaces w
            where w.workspace_id = p_workspace and w.deployment_id = p_deployment and w.owner_id = p_owner;
        if not found then
            raise sqlstate 'PT404' using message = 'workspace unavailable';
        end if;
        update public.sandbox_workspace_states s
        set revision = s.revision + 1,
            state = jsonb_set(
                jsonb_set(s.state, '{admission_closed}', 'false'::jsonb),
                '{shared}', 'true'::jsonb
            ) || case when s.state -> 'admission_closed' = 'true'::jsonb then
                jsonb_build_object('closed_sessions',
                    coalesce(s.state -> 'closed_sessions', '{}'::jsonb)
                    || coalesce((select jsonb_object_agg(b.session_id, true)
                        from public.sandbox_workspace_bindings b
                        where b.workspace_id = target.workspace_id), '{}'::jsonb))
                else '{}'::jsonb end
        where s.deployment_id = p_deployment and s.owner_id = p_owner and s.session_id = target.storage_key
          and coalesce(s.state ->> 'pending_operation', '') = ''
          and coalesce(s.state #>> '{lifecycle,OperationInFlight}', 'false') = 'false'
          and (coalesce(s.state ->> 'admission_closed', 'false') = 'false'
               or (s.state ->> 'provider_id' = '' and s.state #>> '{lifecycle,Phase}' = 'released'));
        if not found then
            raise exception 'workspace transition in progress' using errcode = '23505';
        end if;
    end if;
    insert into public.sandbox_workspace_bindings (deployment_id, session_id, owner_id, workspace_id)
        values (p_deployment, p_session, p_owner, target.workspace_id);
    return query select target.workspace_id, target.storage_key;
end;
$$;
revoke all on function public.bind_sandbox_workspace(text,text,text,uuid,jsonb) from public, anon, authenticated;
grant execute on function public.bind_sandbox_workspace(text,text,text,uuid,jsonb) to service_role;

commit;
