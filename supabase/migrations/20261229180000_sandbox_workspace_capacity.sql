-- Count only workspace allocations; legacy fleet and policy rows have no allocation_id.
create index sandbox_workspace_allocations_idx
    on public.sandbox_workspace_states (deployment_id)
    where nullif(state ->> 'allocation_id', '') is not null;

create function public.reserve_sandbox_workspace(
    p_deployment text, p_session text, p_owner text,
    p_revision bigint, p_state jsonb
)
returns setof public.sandbox_workspace_states
language plpgsql set search_path = pg_catalog
as $$
declare
    capacity bigint;
    workspace public.sandbox_workspace_states%rowtype;
begin
    if p_session in ('_polyagent_policy', '_polyagent_fleet')
       or p_revision is null or p_revision < 1
       or coalesce(p_state ->> 'allocation_id', '') !~ '^[a-zA-Z0-9_-]{1,128}$'
       or coalesce(p_state ->> 'provider_id', '') <> ''
       or coalesce(p_state #>> '{lifecycle,Phase}', '') <> 'released'
       or coalesce(p_state #>> '{lifecycle,OperationInFlight}', '') <> 'true' then
        raise exception 'invalid workspace allocation' using errcode = 'PT400';
    end if;

    -- Serialize new admissions for this deployment across manager processes.
    -- Existing allocations can still finish lifecycle operations independently.
    perform pg_advisory_xact_lock(hashtextextended('polyagent:sandbox-capacity:' || p_deployment, 0));
    select * into workspace
    from public.sandbox_workspace_states
    where deployment_id = p_deployment and session_id = p_session and owner_id = p_owner
    for update;
    if not found or workspace.revision <> p_revision
       or coalesce(workspace.state ->> 'allocation_id', '') <> ''
       or coalesce(workspace.state ->> 'provider_id', '') <> ''
       or coalesce(workspace.state #>> '{lifecycle,OperationInFlight}', '') = 'true' then
        raise exception 'workspace allocation changed' using errcode = 'PT409';
    end if;

    select (state #>> '{policy,max_allocated_instances}')::bigint into capacity
    from public.sandbox_workspace_states
    where deployment_id = p_deployment and session_id = '_polyagent_policy';
    if capacity > 0 then
        if (
            select count(*)
            from public.sandbox_workspace_states
            where deployment_id = p_deployment and nullif(state ->> 'allocation_id', '') is not null
        ) >= capacity then
            raise exception 'deployment sandbox instance limit reached' using errcode = 'PT429';
        end if;
    end if;

    return query update public.sandbox_workspace_states
    set state = p_state, revision = p_revision + 1
    where deployment_id = p_deployment and session_id = p_session and owner_id = p_owner
    returning *;
end;
$$;

revoke all on function public.reserve_sandbox_workspace(text, text, text, bigint, jsonb)
    from public, anon, authenticated;
grant execute on function public.reserve_sandbox_workspace(text, text, text, bigint, jsonb)
    to service_role;
