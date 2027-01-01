# Run only with HBase Shell connected to a disposable standalone instance.
# This creates a unique table and writes synthetic rows.
table_name = 'study_timeline_' + Time.now.utc.strftime('%Y%m%d%H%M%S') + '_' + rand(10000).to_s
create table_name, {NAME => 'p', VERSIONS => 3}

base = 'demo-tenant|order-001|'
key_one = base + '1700000000000|ev-1'
key_two = base + '1700000001500|ev-2'
put table_name, key_one, 'p:state', 'accepted'
now_ms = (Time.now.to_f * 1000).to_i
put table_name, key_two, 'p:state', 'seen', now_ms - 2
put table_name, key_two, 'p:state', 'delivered', now_ms - 1
get table_name, key_two, {COLUMN => 'p:state', VERSIONS => 3}
scan table_name, {STARTROW => base, STOPROW => 'demo-tenant|order-001}', COLUMNS => ['p:state'], LIMIT => 20}
puts 'Study table created: ' + table_name
