from flask import Flask, render_template, request
import psycopg2
from psycopg2.extras import RealDictCursor
import os

app = Flask(__name__)

def get_db_connection():
    return psycopg2.connect(
        host=os.getenv('DB_HOST', 'db'),
        port=os.getenv('DB_PORT', '5432'),
        database=os.getenv('DB_NAME', 'projectdb'),
        user=os.getenv('DB_USER', 'admin'),
        password=os.getenv('DB_PASS', 'password')
    )

@app.route('/')
def index():
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("SELECT tablename FROM pg_tables WHERE schemaname='public';")
    tables = [row[0] for row in cur.fetchall()]
    cur.close()
    conn.close()
    return render_template('tables.html', tables=tables)

@app.route('/table/<table_name>')
def view_table(table_name):
    page = request.args.get('page', 1, type=int)
    sort_col = request.args.get('sort', 'id')
    order = request.args.get('order', 'asc')
    filters = {k[7:]: v for k, v in request.args.items() if k.startswith('filter_') and v}
    
    conn = get_db_connection()
    cur = conn.cursor(cursor_factory=RealDictCursor)
    
    # Get columns
    cur.execute(f"""
        SELECT column_name, data_type
        FROM information_schema.columns 
        WHERE table_name='{table_name}' AND table_schema='public'
        ORDER BY ordinal_position
    """)
    columns = cur.fetchall()
    
    # Build base query
    query = f'SELECT * FROM "{table_name}"'
    params = []
    
    if filters:
        conditions = [f'"{col}" ILIKE %s' for col in filters]
        query += ' WHERE ' + ' AND '.join(conditions)
        params = [f'%{val}%' for val in filters.values()]
    
    # Total count
    count_query = query.replace('SELECT * FROM', 'SELECT COUNT(*) FROM')
    cur.execute(count_query, params)
    total = cur.fetchone()['count']
    
    # Sorted + paginated query
    query += f' ORDER BY "{sort_col}" {"DESC" if order == "desc" else "ASC"}'
    offset = (page - 1) * 20
    query += f' LIMIT 20 OFFSET {offset}'
    
    cur.execute(query, params)
    data = [dict(row) for row in cur.fetchall()]
    
    cur.close()
    conn.close()
    
    return render_template('tables.html', 
                         table=table_name, 
                         columns=columns,
                         data=data,
                         page=page, 
                         total=total,
                         sort=sort_col,
                         order=order,
                         filters=filters)

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000, debug=True)
