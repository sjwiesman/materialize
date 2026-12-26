-- Queries whose materialized views `check.py compare` checks, one per line.
-- name: project_filter
select a + b, a from t where b > 3
-- name: nullable_logic
select a, b is null, b > 2 or a > 4, b > 2 and a > 4, not (b = 3) from t
-- name: case_coalesce
select a, coalesce(b, a, 7), case when b > 3 then a when b is null then -1 else b end from t
-- name: guarded_div
select case when b = 0 then 0 else a / b end from t
-- name: unguarded_div
select a / b from t
-- name: overflow
select a * 2000000000 from t
-- name: text
select name, name = 'ann', name < 'bob' from p
-- name: join2
select t.a, t.b, u.c from t join u on t.b = u.b
-- name: join3_linear
select t.a, u.c, v.d from t, u, v where t.b = u.b and u.c = v.c
-- name: join_expr_key
select t.a, v.d from t join v on t.a + 1 = v.c
-- name: join_nonequi
select t.a, u.c from t join u on t.b = u.b and t.a < u.c
-- name: cross
select t.a, v.c from t, v where t.a < 3 and v.c < 3
-- name: join_mixed_nullability
select t.a, v.d from t join v on t.a = v.c
-- name: delta_indexed
select ti.a, ui.c, vi.d from ti, ui, vi where ti.b = ui.b and ui.c = vi.c
-- name: delta_self
select x.src, y.dst, z.dst as d2 from ei x, ei y, ei z where x.dst = y.src and y.dst = z.src
-- name: triangles
select x.src, y.src as b, z.src as c from ei x, ei y, ei z where x.dst = y.src and y.dst = z.src and z.dst = x.src
-- name: index_scan
select a, b from ti where a > 2
-- name: index_lookup
select a, b from ti where b = 3
-- name: left_join
select t.a, t.b, u.c from t left join u on t.b = u.b
-- name: full_join
select t.a, u.c from t full join u on t.b = u.b
-- name: anti
select a, b from t where not exists (select 1 from u where u.b = t.b)
-- name: semi
select a, b from t where b in (select b from u)
-- name: except_all
select b from t except all select b from u
-- name: except_distinct
select b from t except select b from u
-- name: intersect
select b from t intersect select b from u
-- name: union_all
select a as x from t union all select b from u
-- name: distinct
select distinct b from t
-- name: count_sum
select a, count(*), count(b), sum(b) from t group by a
-- name: global_agg
select count(*), sum(b) from t
-- name: global_agg_empty
select count(*), sum(b) from t where a > 1000
-- name: having
select b, count(*) from t group by b having count(*) > 1
-- name: bool_aggs
select a, bool_and(b > 2), bool_or(b > 2) from t group by a
-- name: count_distinct
select a, count(distinct b), sum(b), sum(distinct b) from t group by a
-- name: min_max
select a, min(b), max(b) from t group by a
-- name: min_max_text
select id % 3, min(name), max(name) from p group by id % 3
-- name: mixed_aggs
select a, min(b), count(*), max(b), sum(b) from t group by a
-- name: join_agg
select u.c, sum(t.a), max(t.b) from t join u on t.b = u.b group by u.c
-- name: topk
select a, b from (select distinct a from t) g, lateral (select b from t where t.a = g.a order by b desc nulls last limit 2)
-- name: topk_offset
select distinct_b from (select distinct b as distinct_b from t) order by distinct_b desc nulls last limit 3 offset 1
-- name: top1
select distinct on (a) a, b from t order by a, b desc
-- name: topk_text
select id, name from p order by name desc nulls last, id limit 3
-- name: scalar_subquery
select a, (select sum(c) from u where u.b = t.b) from t
-- name: scalar_subquery_error
select a, (select c from u where u.b = t.b) from t
-- name: series
select a, g from t, generate_series(1, a) g
-- name: values
select * from (values (1, 'x'), (2, null), (3, 'z')) w(n, s) join t on t.a = w.n
-- name: reach
with mutually recursive r (x int, y int) as (select src, dst from e union select r.x, e.dst from r join e on r.y = e.src) select * from r
-- name: hops_limited
with mutually recursive (return at recursion limit 3) r (x int, y int) as (select src, dst from e union select r.x, e.dst from r join e on r.y = e.src) select * from r
-- name: hops_error
with mutually recursive (error at recursion limit 2) r (x int, y int) as (select src, dst from e union select r.x, e.dst from r join e on r.y = e.src) select * from r
-- name: cc_mutual
with mutually recursive l (n int, c int) as (select n, min(c) from (select src as n, src as c from e union all select dst, dst from e union all select * from m) group by n), m (n int, c int) as (select e.dst, l.c from l join e on l.n = e.src union all select e.src, l.c from l join e on l.n = e.dst) select * from l
-- name: tc_nested
with mutually recursive o (x int) as (select x from (with mutually recursive i (x int) as (select src from e where src < 3 union select dst from e join i on e.src = i.x) select x from i) union select e.src from e join o on e.dst = o.x) select * from o
