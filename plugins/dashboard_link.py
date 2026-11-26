
from airflow.plugins_manager import AirflowPlugin


class StreamlitDashboardPlugin(AirflowPlugin):
    name = "streamlit_dashboard_plugin"

    appbuilder_menu_items = [
        {
            "name": "Streamlit Dashboard",
            "category": "External Tools",
            "href": "http://localhost:8501",
        }
    ]
