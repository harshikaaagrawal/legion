-- 20261203165018 creates four tables, their indexes and thirteen functions, and no trigger (the
-- nine migrations after it, 20261203165019 to 20261203165027, create the twenty-one triggers that
-- run nine of those functions, one table each), replaces the body of one function
-- (messages_search_items_queue), and reads, alters and refuses no stored row: nothing in the schema
-- before it can hold a value this migration would reject, and the tables it creates start empty, so
-- the census counts nothing.
select 0
