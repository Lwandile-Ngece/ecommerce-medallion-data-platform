import psycopg2

conn = psycopg2.connect(host='127.0.0.1', port=5432, dbname='ecommerce', user='postgres', password='LuckyKunene@33')
cur = conn.cursor()
cur.execute('select current_database(), current_user')
print(cur.fetchone())
cur.execute("select schemaname, tablename from pg_tables where schemaname='public' order by tablename")
print(cur.fetchall())
conn.close()
