-- Run against a disposable database after the workspace state and capacity migrations.
begin;
set local role service_role;

insert into public.sandbox_workspace_states
    (deployment_id, session_id, owner_id, revision, state)
values
    ('capacity-test', 'one', 'owner-a', 1, '{}'),
    ('capacity-test', 'two', 'owner-b', 1, '{}'),
    ('capacity-test', 'three', 'owner-c', 1, '{}'),
    ('capacity-test', 'four', 'owner-d', 1, '{}');

do $$
declare
    creating jsonb := '{"lifecycle":{"Phase":"released","OperationInFlight":true}}';
begin
    perform public.reserve_sandbox_workspace('capacity-test', 'one', 'owner-a', 1,
        creating || '{"allocation_id":"alloc-one"}');
    perform public.reserve_sandbox_workspace('capacity-test', 'two', 'owner-b', 1,
        creating || '{"allocation_id":"alloc-two"}');

    insert into public.sandbox_workspace_states
        (deployment_id, session_id, owner_id, revision, state)
    values ('capacity-test', '_polyagent_policy', '_polyagent_policy', 1,
        '{"policy":{"max_allocated_instances":2}}');

    update public.sandbox_workspace_states
    set state = '{"allocation_id":"alloc-one","lifecycle":{"Phase":"sleeping"}}',
        revision = 3
    where deployment_id = 'capacity-test' and session_id = 'one';

    begin
        perform public.reserve_sandbox_workspace('capacity-test', 'three', 'owner-c', 1,
            creating || '{"allocation_id":"alloc-three"}');
        raise exception 'limit skipped a sleeping or creating allocation';
    exception when sqlstate 'PT429' then null;
    end;

    update public.sandbox_workspace_states
    set state = '{}', revision = 4
    where deployment_id = 'capacity-test' and session_id = 'one';

    begin
        perform public.reserve_sandbox_workspace('capacity-test', 'three', 'wrong-owner', 1,
            creating || '{"allocation_id":"alloc-three"}');
        raise exception 'wrong owner reserved a workspace';
    exception when sqlstate 'PT409' then null;
    end;

    perform public.reserve_sandbox_workspace('capacity-test', 'three', 'owner-c', 1,
        creating || '{"allocation_id":"alloc-three"}');

    update public.sandbox_workspace_states
    set state = '{"policy":{"max_allocated_instances":0}}', revision = 2
    where deployment_id = 'capacity-test' and session_id = '_polyagent_policy';

    perform public.reserve_sandbox_workspace('capacity-test', 'four', 'owner-d', 1,
        creating || '{"allocation_id":"alloc-four"}');
end;
$$;

set local role authenticated;
do $$
begin
    begin
        perform public.reserve_sandbox_workspace('capacity-test', 'one', 'owner-a', 4, '{}');
        raise exception 'browser role had access to the reservation function';
    exception when insufficient_privilege then null;
    end;
end;
$$;
rollback;
