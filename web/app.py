from flask import Flask, render_template, request, redirect, url_for, flash
import psycopg2
from psycopg2.extras import RealDictCursor
import os
import json
import time  # 🔥 FIXED: Missing import
from kafka_producer import DBEventProducer

app = Flask(__name__)
app.secret_key = 'db-viewer-secret-key-2026'

print("🔄 Initializing Kafka producer...")
producer = DBEventProducer()
print("✅ Producer ready!")

def get_db_connection():
    return psycopg2.connect(
        host=os.getenv('DB_HOST', 'db'),
        port=os.getenv('DB_PORT', '5432'),
        database=os.getenv('DB_NAME', 'projectdb'),
        user=os.getenv('DB_USER', 'admin'),
        password=os.getenv('DB_PASS', 'password')
    )

def get_filter_conditions(columns, filters):
    conditions = []
    params = []
    
    for col_name, col_value in filters.items():
        col_info = next((c for c in columns if c['column_name'] == col_name), None)
        if not col_info:
            continue
            
        if col_info['data_type'] in ['integer', 'bigint', 'smallint', 'numeric', 'decimal']:
            try:
                int(col_value)
                conditions.append(f'"{col_name}" = %s')
                params.append(col_value)
            except ValueError:
                conditions.append(f'"{col_name}"::text ILIKE %s')
                params.append(f'%{col_value}%')
        else:
            conditions.append(f'"{col_name}" ILIKE %s')
            params.append(f'%{col_value}%')
    
    return conditions, params

@app.route('/')
def index():
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("SELECT tablename FROM pg_tables WHERE schemaname='public';")
    tables = [row[0] for row in cur.fetchall()]
    cur.close()
    conn.close()
    return render_template('tables.html', tables=tables)

@app.route('/events')
def live_events():
    print("🎉 LIVE KAFKA CONSUMER STARTING...")
    
    try:
        from confluent_kafka import Consumer
        
        # EXACT terminal consumer config + more time
        consumer = Consumer({
            'bootstrap.servers': 'kafka:9092',
            'group.id': f'web-events-{int(time.time())}',
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': True  # 🔥 FIXED: Auto commit
        })
        consumer.subscribe(['db-events'])
        
        print("📡 Polling Kafka (5s timeout)...")
        events = []
        start_time = time.time()
        
        # 🔥 FIXED: 5 SECOND TIMEOUT (50x more polling)
        while len(events) < 20 and (time.time() - start_time) < 5:
            msg = consumer.poll(0.1)
            if msg and not msg.error():
                try:
                    event = json.loads(msg.value().decode('utf-8'))
                    events.append(event)
                    print(f"✅ LIVE: {event['table']} {event['operation']} ID:{event['record_id']}")
                except Exception as e:
                    print(f"⚠️ Bad event: {e}")
        
        consumer.close()
        print(f"📊 Found {len(events)} TOTAL events, showing last 5")
        
        recent_events = events[-5:]  # Newest 5
        return render_template('events.html', events=recent_events)
        
    except Exception as e:
        print(f"❌ KAFKA ERROR: {e}")
        return f"""
        <h1>🔍 DEBUG: Kafka Working in Terminal</h1>
        <p>✅ Terminal: <code>docker exec -it project-kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic db-events</code></p>
        <p>❌ Web error: <code>{str(e)}</code></p>
        <p><a href="/table/users">← Add user (terminal will show it)</a></p>
        """

@app.route('/table/<table_name>')
def view_table(table_name):
    page = request.args.get('page', 1, type=int)
    sort_col = request.args.get('sort', 'id')
    order = request.args.get('order', 'asc')
    filters = {k[7:]: v for k, v in request.args.items() if k.startswith('filter_') and v}
    
    conn = get_db_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    
    cur.execute("""
        SELECT column_name, data_type, is_nullable
        FROM information_schema.columns 
        WHERE table_name=%s AND table_schema='public'
        ORDER BY ordinal_position
    """, (table_name,))
    columns = cur.fetchall()
    
    query = f'SELECT * FROM "{table_name}"'
    conditions, params = get_filter_conditions(columns, filters)
    
    if conditions:
        query += ' WHERE ' + ' AND '.join(conditions)
    
    count_query = query.replace('SELECT * FROM', 'SELECT COUNT(*) FROM')
    cur.execute(count_query, params)
    total = cur.fetchone()['count']
    
    query += f' ORDER BY "{sort_col}" {"DESC" if order == "desc" else "ASC"}'
    offset = (page - 1) * 20
    query += f' LIMIT 20 OFFSET %s'
    params.append(offset)
    
    cur.execute(query, params)
    data = [dict(row) for row in cur.fetchall()]
    
    cur.close()
    conn.close()
    
    return render_template('table_detail.html', 
                         table=table_name, 
                         columns=columns,
                         data=data,
                         page=page, 
                         total=total,
                         sort=sort_col,
                         order=order,
                         filters=filters)

@app.route('/table/<table_name>/add', methods=['GET', 'POST'])
def add_record(table_name):
    conn = get_db_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    
    cur.execute("""
        SELECT column_name, data_type, is_nullable, column_default
        FROM information_schema.columns 
        WHERE table_name=%s AND table_schema='public' AND column_name != 'id'
        ORDER BY ordinal_position
    """, (table_name,))
    columns = cur.fetchall()
    
    if request.method == 'POST':
        columns_list = [col['column_name'] for col in columns]
        values = [request.form.get(col['column_name']) or '' for col in columns]
        new_data = dict(zip(columns_list, values))
        
        placeholders = ', '.join(['%s'] * len(columns_list))
        query = f'INSERT INTO "{table_name}" ({", ".join(columns_list)}) VALUES ({placeholders}) RETURNING id'
        
        try:
            cur.execute(query, values)
            new_id = cur.fetchone()['id']
            conn.commit()
            producer.send_event(table_name, 'CREATE', new_id, new_data)
            print(f"🔥 SENT KAFKA: CREATE {table_name} ID:{new_id}")  # Debug
            flash(f'Record #{new_id} added to {table_name}!', 'success')
            cur.close()
            conn.close()
            return redirect(url_for('view_table', table_name=table_name))
        except Exception as e:
            conn.rollback()
            flash(f'Error: {str(e)}', 'error')
    
    cur.close()
    conn.close()
    return render_template('add_record.html', table=table_name, columns=columns)

@app.route('/table/<table_name>/<int:record_id>/edit', methods=['GET', 'POST'])
def edit_record(table_name, record_id):
    conn = get_db_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    
    cur.execute("""
        SELECT column_name, data_type, is_nullable
        FROM information_schema.columns 
        WHERE table_name=%s AND table_schema='public' AND column_name != 'id'
        ORDER BY ordinal_position
    """, (table_name,))
    columns = cur.fetchall()
    
    cur.execute(f'SELECT * FROM "{table_name}" WHERE id = %s', (record_id,))
    record = cur.fetchone()
    
    if not record:
        flash('Record not found!', 'error')
        return redirect(url_for('view_table', table_name=table_name))
    
    if request.method == 'POST':
        columns_list = [c['column_name'] for c in columns]
        values = [request.form.get(c['column_name']) or '' for c in columns]
        new_data = dict(zip(columns_list, values))
        
        set_clause = ', '.join([f'"{col}" = %s' for col in columns_list])
        values.append(record_id)
        query = f'UPDATE "{table_name}" SET {set_clause} WHERE id = %s'
        
        try:
            cur.execute(query, values)
            conn.commit()
            producer.send_event(table_name, 'UPDATE', record_id, new_data)
            print(f"🔥 SENT KAFKA: UPDATE {table_name} ID:{record_id}")
            flash('Record updated!', 'success')
            cur.close()
            conn.close()
            return redirect(url_for('view_table', table_name=table_name))
        except Exception as e:
            conn.rollback()
            flash(f'Error: {str(e)}', 'error')
    
    cur.close()
    conn.close()
    return render_template('edit_record.html', table=table_name, record=record, columns=columns)

@app.route('/table/<table_name>/<int:record_id>/delete', methods=['POST'])
def delete_record(table_name, record_id):
    conn = get_db_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    
    cur.execute(f'SELECT * FROM "{table_name}" WHERE id = %s', (record_id,))
    deleted_record = cur.fetchone()
    
    try:
        cur.execute(f'DELETE FROM "{table_name}" WHERE id = %s', (record_id,))
        conn.commit()
        producer.send_event(table_name, 'DELETE', record_id, dict(deleted_record) if deleted_record else None)
        print(f"🔥 SENT KAFKA: DELETE {table_name} ID:{record_id}")
        flash('Record deleted!', 'success')
    except Exception as e:
        conn.rollback()
        flash(f'Error: {str(e)}', 'error')
    finally:
        cur.close()
        conn.close()
    
    return redirect(url_for('view_table', table_name=table_name))

@app.route('/kafka-test')
def kafka_test():
    producer.send_event('test', 'TEST', 999, {'message': 'Hello Kafka!'})
    print("🔥 SENT KAFKA TEST EVENT")
    return '<h1>✅ Kafka Test Event Sent! Check terminal + /events</h1>'

print("🚀 ALL ROUTES REGISTERED - Flask Ready!")
if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000, debug=False)
