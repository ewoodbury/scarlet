select count(*) c from (select WatchID - lag(WatchID) over (partition by UserID order by EventTime, WatchID) d from hits) t where d > 0
