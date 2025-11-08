create schema if not exists dba;
create view dba.stat_activity as 
 SELECT datid,
    datname,
    pid,
    usesysid,
    usename,
    application_name,
    client_addr,
    client_hostname,
    client_port,
    backend_start,
    xact_start,
    query_start,
    state_change,
    wait_event_type,
    wait_event,
    state,
    backend_xid,
    backend_xmin,
    btrim(regexp_replace(query, '\s+'::text, ' '::text, 'g'::text)) AS query,
    backend_type
   FROM pg_stat_activity;

create view dba.activity as  
SELECT now() - xact_start AS x_age,
    pid,
    state,
    wait_event,
    query::character varying(80) AS query
   FROM dba.stat_activity
  WHERE state <> 'idle'::text
  ORDER BY (now() - xact_start) DESC NULLS LAST;

create view dba.lock as 
 SELECT blocking_locks.pid AS blocking_pid,
    blocking_activity.usename AS blocking_user,
    btrim(regexp_replace(blocking_activity.query, '\s+'::text, ' '::text, 'g'::text))::character varying(60) AS blocking_statement,
    blocked_locks.pid AS blocked_pid,
    blocked_activity.usename AS blocked_user,
    btrim(regexp_replace(blocked_activity.query, '\s+'::text, ' '::text, 'g'::text))::character varying(60) AS blocked_statement,
    blocked_activity.wait_event AS blocked_wait_event,
    blocked_activity.wait_event_type AS blocked_wait_event_type,
    now() - blocked_activity.state_change AS blocked_duration
   FROM pg_locks blocked_locks
     JOIN pg_stat_activity blocked_activity ON blocked_activity.pid = blocked_locks.pid
     JOIN pg_locks blocking_locks ON blocking_locks.locktype = blocked_locks.locktype AND NOT blocking_locks.database IS DISTINCT FROM blocked_locks.database AND NOT blocking_locks.relation IS DISTINCT FROM blocked_locks.relation AND NOT blocking_locks.page IS DISTINCT FROM blocked_locks.page AND NOT blocking_locks.tuple IS DISTINCT FROM blocked_locks.tuple AND NOT blocking_locks.virtualxid IS DISTINCT FROM blocked_locks.virtualxid AND NOT blocking_locks.transactionid IS DISTINCT FROM blocked_locks.transactionid AND NOT blocking_locks.classid IS DISTINCT FROM blocked_locks.classid AND NOT blocking_locks.objid IS DISTINCT FROM blocked_locks.objid AND NOT blocking_locks.objsubid IS DISTINCT FROM blocked_locks.objsubid AND blocking_locks.pid <> blocked_locks.pid
     JOIN pg_stat_activity blocking_activity ON blocking_activity.pid = blocking_locks.pid
  WHERE NOT blocked_locks.granted;

  create view dba.lock_dependencies as 
   SELECT a.blocking_pid,
    a.blocking_statement,
    a.blocked_pid,
    a.blocked_statement,
    a.blocked_duration,
    b.seq AS sequence_of_locks
   FROM dba.lock a,
    dba.lock_hierarchy b
  WHERE a.blocking_pid = b.blocker_pid AND a.blocked_pid = b.pid
  ORDER BY a.blocked_duration DESC;


create view dba.lock_hierarchy as
 WITH RECURSIVE c(requested, current) AS (
         VALUES ('AccessShareLock'::text,'AccessExclusiveLock'::text), ('RowShareLock'::text,'ExclusiveLock'::text), ('RowShareLock'::text,'AccessExclusiveLock'::text), ('RowExclusiveLock'::text,'ShareLock'::text), ('RowExclusiveLock'::text,'ShareRowExclusiveLock'::text), ('RowExclusiveLock'::text,'ExclusiveLock'::text), ('RowExclusiveLock'::text,'AccessExclusiveLock'::text), ('ShareUpdateExclusiveLock'::text,'ShareUpdateExclusiveLock'::text), ('ShareUpdateExclusiveLock'::text,'ShareLock'::text), ('ShareUpdateExclusiveLock'::text,'ShareRowExclusiveLock'::text), ('ShareUpdateExclusiveLock'::text,'ExclusiveLock'::text), ('ShareUpdateExclusiveLock'::text,'AccessExclusiveLock'::text), ('ShareLock'::text,'RowExclusiveLock'::text), ('ShareLock'::text,'ShareUpdateExclusiveLock'::text), ('ShareLock'::text,'ShareRowExclusiveLock'::text), ('ShareLock'::text,'ExclusiveLock'::text), ('ShareLock'::text,'AccessExclusiveLock'::text), ('ShareRowExclusiveLock'::text,'RowExclusiveLock'::text), ('ShareRowExclusiveLock'::text,'ShareUpdateExclusiveLock'::text), ('ShareRowExclusiveLock'::text,'ShareLock'::text), ('ShareRowExclusiveLock'::text,'ShareRowExclusiveLock'::text), ('ShareRowExclusiveLock'::text,'ExclusiveLock'::text), ('ShareRowExclusiveLock'::text,'AccessExclusiveLock'::text), ('ExclusiveLock'::text,'RowShareLock'::text), ('ExclusiveLock'::text,'RowExclusiveLock'::text), ('ExclusiveLock'::text,'ShareUpdateExclusiveLock'::text), ('ExclusiveLock'::text,'ShareLock'::text), ('ExclusiveLock'::text,'ShareRowExclusiveLock'::text), ('ExclusiveLock'::text,'ExclusiveLock'::text), ('ExclusiveLock'::text,'AccessExclusiveLock'::text), ('AccessExclusiveLock'::text,'AccessShareLock'::text), ('AccessExclusiveLock'::text,'RowShareLock'::text), ('AccessExclusiveLock'::text,'RowExclusiveLock'::text), ('AccessExclusiveLock'::text,'ShareUpdateExclusiveLock'::text), ('AccessExclusiveLock'::text,'ShareLock'::text), ('AccessExclusiveLock'::text,'ShareRowExclusiveLock'::text), ('AccessExclusiveLock'::text,'ExclusiveLock'::text), ('AccessExclusiveLock'::text,'AccessExclusiveLock'::text)
        ), l AS (
         SELECT ROW(pg_locks.locktype, pg_locks.database, pg_locks.relation::regclass::text, pg_locks.page, pg_locks.tuple, pg_locks.virtualxid, pg_locks.transactionid, pg_locks.classid, pg_locks.objid, pg_locks.objsubid) AS target,
            pg_locks.virtualtransaction,
            pg_locks.pid,
            pg_locks.mode,
            pg_locks.granted
           FROM pg_locks
        ), t AS (
         SELECT blocker.target AS blocker_target,
            blocker.pid AS blocker_pid,
            blocker.mode AS blocker_mode,
            blocked.target,
            blocked.pid,
            blocked.mode
           FROM l blocker
             JOIN l blocked ON NOT blocked.granted AND blocker.granted AND blocked.pid <> blocker.pid AND NOT blocked.target IS DISTINCT FROM blocker.target
             JOIN c ON c.requested = blocked.mode AND c.current = blocker.mode
        ), r AS (
         SELECT t.blocker_target::text AS blocker_target,
            t.blocker_pid,
            t.blocker_mode,
            1 AS depth,
            t.target::text AS target,
            t.pid,
            t.mode,
            (t.blocker_pid::text || ','::text) || t.pid::text AS seq
           FROM t
        UNION ALL
         SELECT blocker.blocker_target,
            blocker.blocker_pid,
            blocker.blocker_mode,
            blocker.depth + 1,
            blocked.target::text AS target,
            blocked.pid,
            blocked.mode,
            (blocker.seq || ','::text) || blocked.pid::text
           FROM r blocker
             JOIN t blocked ON blocked.blocker_pid = blocker.pid
          WHERE blocker.depth < 1000
        )
 SELECT blocker_target,
    blocker_pid,
    blocker_mode,
    depth,
    target,
    pid,
    mode,
    seq
   FROM r
  ORDER BY seq;
