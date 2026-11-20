import os
SECRET_KEY = os.environ['SUPERSET_SECRET_KEY']
SQLALCHEMY_DATABASE_URI = 'postgresql+psycopg2://postgres:'+os.environ['POSTGRES_PASSWORD']+'@postgres:5432/superset'
WTF_CSRF_ENABLED = True
FEATURE_FLAGS = {"ENABLE_TEMPLATE_PROCESSING": False}
