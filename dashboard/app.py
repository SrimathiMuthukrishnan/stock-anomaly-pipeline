#!/usr/bin/env python3
"""
Real-time Stock Anomaly Detection Dashboard
"""
import os
import logging
from datetime import datetime, timedelta
import pandas as pd
import psycopg2
from psycopg2.extras import RealDictCursor
import plotly.graph_objs as go
import plotly.express as px
from dash import Dash, dcc, html, Input, Output
import dash_bootstrap_components as dbc

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class DashboardDataProvider:
    """Provides data from PostgreSQL for dashboard"""

    def __init__(self, postgres_config: dict):
        self.postgres_config = postgres_config

    def get_connection(self):
        """Create PostgreSQL connection"""
        return psycopg2.connect(
            host=self.postgres_config['host'],
            port=self.postgres_config['port'],
            database=self.postgres_config['database'],
            user=self.postgres_config['user'],
            password=self.postgres_config['password'],
            cursor_factory=RealDictCursor
        )

    def get_recent_prices(self, hours: int = 1) -> pd.DataFrame:
        """Get recent stock prices"""
        query = """
        SELECT symbol, price, volume, timestamp
        FROM stock_prices
        WHERE timestamp >= NOW() - INTERVAL '%s hours'
        ORDER BY timestamp DESC
        LIMIT 1000
        """
        try:
            with self.get_connection() as conn:
                df = pd.read_sql_query(query, conn, params=(hours,))
                return df
        except Exception as e:
            logger.error(f"Error fetching recent prices: {e}")
            return pd.DataFrame()

    def get_recent_anomalies(self, hours: int = 24) -> pd.DataFrame:
        """Get recent anomalies"""
        query = """
        SELECT
            symbol, price, expected_price, deviation_percent,
            anomaly_score, anomaly_type, timestamp, detected_at
        FROM anomalies
        WHERE detected_at >= NOW() - INTERVAL '%s hours'
        ORDER BY detected_at DESC
        LIMIT 100
        """
        try:
            with self.get_connection() as conn:
                df = pd.read_sql_query(query, conn, params=(hours,))
                return df
        except Exception as e:
            logger.error(f"Error fetching anomalies: {e}")
            return pd.DataFrame()

    def get_anomaly_counts(self) -> pd.DataFrame:
        """Get anomaly counts by symbol"""
        query = """
        SELECT
            symbol,
            COUNT(*) as anomaly_count,
            AVG(anomaly_score) as avg_score,
            MAX(detected_at) as last_anomaly
        FROM anomalies
        WHERE detected_at >= NOW() - INTERVAL '24 hours'
        GROUP BY symbol
        ORDER BY anomaly_count DESC
        """
        try:
            with self.get_connection() as conn:
                df = pd.read_sql_query(query, conn)
                return df
        except Exception as e:
            logger.error(f"Error fetching anomaly counts: {e}")
            return pd.DataFrame()

    def get_statistics(self) -> dict:
        """Get overall statistics"""
        try:
            with self.get_connection() as conn:
                cursor = conn.cursor()

                # Total records
                cursor.execute(
                    "SELECT COUNT(*) FROM stock_prices WHERE timestamp >= NOW() - INTERVAL '24 hours'"
                )
                total_records = cursor.fetchone()[0]

                # Total anomalies
                cursor.execute(
                    "SELECT COUNT(*) FROM anomalies WHERE detected_at >= NOW() - INTERVAL '24 hours'"
                )
                total_anomalies = cursor.fetchone()[0]

                # Unique symbols
                cursor.execute("SELECT COUNT(DISTINCT symbol) FROM stock_prices")
                unique_symbols = cursor.fetchone()[0]

                # Latest timestamp
                cursor.execute("SELECT MAX(timestamp) FROM stock_prices")
                latest_timestamp = cursor.fetchone()[0]

                cursor.close()

                return {
                    'total_records': total_records,
                    'total_anomalies': total_anomalies,
                    'unique_symbols': unique_symbols,
                    'latest_timestamp': latest_timestamp,
                    'anomaly_rate': (total_anomalies / total_records * 100)
                                   if total_records > 0 else 0
                }
        except Exception as e:
            logger.error(f"Error fetching statistics: {e}")
            return {
                'total_records': 0,
                'total_anomalies': 0,
                'unique_symbols': 0,
                'latest_timestamp': None,
                'anomaly_rate': 0
            }


# Initialize data provider
postgres_config = {
    'host': os.getenv('POSTGRES_HOST', 'localhost'),
    'port': os.getenv('POSTGRES_PORT', '5432'),
    'database': os.getenv('POSTGRES_DB', 'stockdata'),
    'user': os.getenv('POSTGRES_USER', 'dataengineer'),
    'password': os.getenv('POSTGRES_PASSWORD', 'pipeline2024')
}

data_provider = DashboardDataProvider(postgres_config)

# Initialize Dash app
app = Dash(__name__, external_stylesheets=[dbc.themes.CYBORG])
app.title = "Stock Anomaly Detection Dashboard"

# Layout
app.layout = dbc.Container([
    dbc.Row([
        dbc.Col([
            html.H1("🚀 Real-Time Stock Anomaly Detection",
                   className="text-center mb-4 mt-4"),
            html.P("Powered by Kafka + Spark + PostgreSQL",
                  className="text-center text-muted mb-4")
        ])
    ]),

    # Statistics cards
    dbc.Row([
        dbc.Col([
            dbc.Card([
                dbc.CardBody([
                    html.H4("Total Records (24h)", className="card-title"),
                    html.H2(id="stat-total-records", className="text-success")
                ])
            ])
        ], width=3),
        dbc.Col([
            dbc.Card([
                dbc.CardBody([
                    html.H4("Anomalies Detected", className="card-title"),
                    html.H2(id="stat-anomalies", className="text-danger")
                ])
            ])
        ], width=3),
        dbc.Col([
            dbc.Card([
                dbc.CardBody([
                    html.H4("Anomaly Rate", className="card-title"),
                    html.H2(id="stat-anomaly-rate", className="text-warning")
                ])
            ])
        ], width=3),
        dbc.Col([
            dbc.Card([
                dbc.CardBody([
                    html.H4("Tracked Symbols", className="card-title"),
                    html.H2(id="stat-symbols", className="text-info")
                ])
            ])
        ], width=3),
    ], className="mb-4"),

    # Charts
    dbc.Row([
        dbc.Col([
            dbc.Card([
                dbc.CardHeader("Stock Prices Over Time"),
                dbc.CardBody([
                    dcc.Graph(id="price-chart")
                ])
            ])
        ], width=8),
        dbc.Col([
            dbc.Card([
                dbc.CardHeader("Anomalies by Symbol"),
                dbc.CardBody([
                    dcc.Graph(id="anomaly-bar-chart")
                ])
            ])
        ], width=4),
    ], className="mb-4"),

    # Recent anomalies table
    dbc.Row([
        dbc.Col([
            dbc.Card([
                dbc.CardHeader("Recent Anomalies Detected"),
                dbc.CardBody([
                    html.Div(id="anomaly-table")
                ])
            ])
        ])
    ], className="mb-4"),

    # Auto-refresh interval
    dcc.Interval(
        id='interval-component',
        interval=5*1000,  # Update every 5 seconds
        n_intervals=0
    ),

    # Footer
    dbc.Row([
        dbc.Col([
            html.Hr(),
            html.P([
                "Last updated: ",
                html.Span(id="last-update", className="text-muted")
            ], className="text-center")
        ])
    ])

], fluid=True, style={'backgroundColor': '#1e1e1e'})


# Callbacks
@app.callback(
    [
        Output("stat-total-records", "children"),
        Output("stat-anomalies", "children"),
        Output("stat-anomaly-rate", "children"),
        Output("stat-symbols", "children"),
        Output("last-update", "children")
    ],
    Input("interval-component", "n_intervals")
)
def update_statistics(n):
    """Update statistics cards"""
    stats = data_provider.get_statistics()

    return (
        f"{stats['total_records']:,}",
        f"{stats['total_anomalies']:,}",
        f"{stats['anomaly_rate']:.2f}%",
        f"{stats['unique_symbols']}",
        datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    )


@app.callback(
    Output("price-chart", "figure"),
    Input("interval-component", "n_intervals")
)
def update_price_chart(n):
    """Update stock price chart"""
    df = data_provider.get_recent_prices(hours=1)

    if df.empty:
        return go.Figure().add_annotation(
            text="No data available",
            xref="paper", yref="paper",
            x=0.5, y=0.5, showarrow=False
        )

    fig = px.line(
        df,
        x='timestamp',
        y='price',
        color='symbol',
        title="Stock Prices (Last Hour)",
        labels={'price': 'Price ($)', 'timestamp': 'Time'}
    )

    fig.update_layout(
        template="plotly_dark",
        hovermode='x unified',
        xaxis_title="Time",
        yaxis_title="Price ($)"
    )

    return fig


@app.callback(
    Output("anomaly-bar-chart", "figure"),
    Input("interval-component", "n_intervals")
)
def update_anomaly_chart(n):
    """Update anomaly count chart"""
    df = data_provider.get_anomaly_counts()

    if df.empty:
        return go.Figure().add_annotation(
            text="No anomalies detected",
            xref="paper", yref="paper",
            x=0.5, y=0.5, showarrow=False
        )

    fig = px.bar(
        df,
        x='symbol',
        y='anomaly_count',
        title="Anomalies by Symbol (24h)",
        labels={'anomaly_count': 'Count', 'symbol': 'Symbol'},
        color='avg_score',
        color_continuous_scale='Reds'
    )

    fig.update_layout(
        template="plotly_dark",
        showlegend=False
    )

    return fig


@app.callback(
    Output("anomaly-table", "children"),
    Input("interval-component", "n_intervals")
)
def update_anomaly_table(n):
    """Update recent anomalies table"""
    df = data_provider.get_recent_anomalies(hours=24)

    if df.empty:
        return html.P("No recent anomalies detected", className="text-muted")

    # Format the dataframe
    df['detected_at'] = pd.to_datetime(df['detected_at']).dt.strftime('%Y-%m-%d %H:%M:%S')
    df['price'] = df['price'].apply(lambda x: f"${x:.2f}")
    df['expected_price'] = df['expected_price'].apply(lambda x: f"${x:.2f}")
    df['deviation_percent'] = df['deviation_percent'].apply(lambda x: f"{x:.2f}%")
    df['anomaly_score'] = df['anomaly_score'].apply(lambda x: f"{x:.2f}")

    # Select columns to display
    display_df = df[[
        'symbol', 'price', 'expected_price', 'deviation_percent',
        'anomaly_score', 'anomaly_type', 'detected_at'
    ]].head(10)

    # Create table
    table = dbc.Table.from_dataframe(
        display_df,
        striped=True,
        bordered=True,
        hover=True,
        responsive=True,
        className="table-dark"
    )

    return table


# Expose server for gunicorn
server = app.server

if __name__ == '__main__':
    logger.info("Starting Dashboard on http://0.0.0.0:8050")
    app.run_server(host='0.0.0.0', port=8050, debug=False)
