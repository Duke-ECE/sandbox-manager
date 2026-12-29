-- Load the fixture before applying the workspace identity migration.
-- Run this script only against a disposable database.
insert into public.sandbox_workspace_states
    (deployment_id, session_id, owner_id, revision, state)
values ('test-deploy', 'legacy-session', 'original-owner', 1, '{}');
update public.sandbox_workspace_states
set revision = 2,
    state = '{"archive":{"object_key":"workspaces/dev/legacy-session/archive.zip","generation":2},"provider_id":"legacy-provider"}'
where deployment_id = 'test-deploy' and session_id = 'legacy-session';

\ir ../supabase/migrations/20261229010000_shared_workspace_identity.sql

begin;
set local role service_role;
do $$
declare
    workspace uuid;
begin
    select workspace_id into strict workspace from public.sandbox_workspace_bindings
    where deployment_id = 'test-deploy' and session_id = 'legacy-session';

    if not exists (
        select 1 from public.sandbox_workspace_states
        where session_id = 'legacy-session' and revision = 2
          and state = '{"archive":{"object_key":"workspaces/dev/legacy-session/archive.zip","generation":2},"provider_id":"legacy-provider"}'::jsonb
    ) then
        raise exception 'migration changed existing state, provider or archive';
    end if;

    perform 1 from public.bind_sandbox_workspace('test-deploy', 'sess-sibling', 'original-owner', workspace, null)
    where workspace_id = workspace and storage_key = 'legacy-session';
    if not found then raise exception 'shared binding returned wrong identity'; end if;
    update public.sandbox_workspace_bindings set ended_at = now()
    where deployment_id = 'test-deploy' and session_id = 'legacy-session';
    if not exists (
        select 1 from public.sandbox_workspace_bindings
        where session_id = 'sess-sibling' and ended_at is null and workspace_id = workspace
    ) then
        raise exception 'ending one binding changed the sibling';
    end if;

    begin
        perform public.bind_sandbox_workspace('test-deploy', 'sess-foreign', 'other-owner', workspace, null);
        raise exception 'foreign workspace accepted';
    exception when sqlstate 'PT404' then null;
    end;
    if (select state -> 'archive' ->> 'object_key' from public.sandbox_workspace_states
        where session_id = 'legacy-session') <> 'workspaces/dev/legacy-session/archive.zip' then
        raise exception 'selecting a workspace changed its archive pointer';
    end if;
end;
$$;
set local role authenticated;
do $$
begin
    begin
        perform 1 from public.sandbox_workspace_bindings;
        raise exception 'browser could read workspace bindings';
    exception when insufficient_privilege then null;
    end;
end;
$$;
rollback;
