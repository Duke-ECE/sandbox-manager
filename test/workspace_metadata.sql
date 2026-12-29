-- Run only against a disposable database after the workspace-state migration.
-- A single transaction leaves no test rows behind.
begin;
set local role service_role;
insert into public.sandbox_workspace_states values
    ('test-deploy', 'test-session', 'test-owner', 1, '{"probe":true}');

do $$
declare affected integer;
begin
    update public.sandbox_workspace_states set revision = 2, state = '{"probe":false}'
        where deployment_id = 'test-deploy' and session_id = 'test-session'
          and owner_id = 'test-owner' and revision = 1;
    get diagnostics affected = row_count;
    if affected <> 1 then raise exception 'first CAS did not win'; end if;
    update public.sandbox_workspace_states set revision = 2
        where deployment_id = 'test-deploy' and session_id = 'test-session'
          and owner_id = 'test-owner' and revision = 1;
    get diagnostics affected = row_count;
    if affected <> 0 then raise exception 'stale CAS overwrote state'; end if;
    begin
        update public.sandbox_workspace_states set owner_id = 'other', revision = 3
            where deployment_id = 'test-deploy' and session_id = 'test-session';
        raise exception 'owner changed';
    exception when check_violation then null;
    end;
    begin
        update public.sandbox_workspace_states set revision = 4
            where deployment_id = 'test-deploy' and session_id = 'test-session';
        raise exception 'revision skipped';
    exception when check_violation then null;
    end;
end;
$$;

set local role anon;
do $$
begin
    begin
        perform * from public.sandbox_workspace_states;
        raise exception 'anonymous read was allowed';
    exception when insufficient_privilege then null;
    end;
end;
$$;

set local role authenticated;
do $$
begin
    begin
        update public.sandbox_workspace_states set revision = 3;
        raise exception 'browser mutation was allowed';
    exception when insufficient_privilege then null;
    end;
end;
$$;
rollback;
