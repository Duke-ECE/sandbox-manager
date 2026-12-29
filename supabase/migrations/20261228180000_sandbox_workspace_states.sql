-- Service-owned workspace metadata. No browser access or automatic data seed.
-- CAS updates must match deployment, session, owner and the expected revision.
create table public.sandbox_workspace_states (
    deployment_id text collate "C" not null check (deployment_id ~ '^[a-zA-Z0-9_-]{1,128}$'),
    session_id text collate "C" not null check (session_id ~ '^[a-zA-Z0-9_-]{1,128}$'),
    owner_id text not null check (owner_id ~ '^[a-zA-Z0-9_-]{1,128}$'),
    revision bigint not null check (revision between 1 and 9007199254740991),
    state jsonb not null check (jsonb_typeof(state) = 'object' and octet_length(state::text) <= 65536),
    primary key (deployment_id, session_id)
);

alter table public.sandbox_workspace_states enable row level security;
revoke all on public.sandbox_workspace_states from public, anon, authenticated;
grant select, insert, update on public.sandbox_workspace_states to service_role;

create function public.guard_sandbox_workspace_revision()
returns trigger language plpgsql set search_path = pg_catalog as $$
begin
    if TG_OP = 'INSERT' then
        if NEW.revision <> 1 then
            raise exception 'initial workspace revision must be one' using errcode = '23514';
        end if;
    elsif NEW.deployment_id <> OLD.deployment_id or NEW.session_id <> OLD.session_id
       or NEW.owner_id <> OLD.owner_id or NEW.revision <> OLD.revision + 1 then
        raise exception 'workspace identity is immutable and revision must advance by one' using errcode = '23514';
    end if;
    return NEW;
end;
$$;

revoke all on function public.guard_sandbox_workspace_revision() from public, anon, authenticated;
grant execute on function public.guard_sandbox_workspace_revision() to service_role;
create trigger sandbox_workspace_revision_guard
before insert or update on public.sandbox_workspace_states
for each row execute function public.guard_sandbox_workspace_revision();
