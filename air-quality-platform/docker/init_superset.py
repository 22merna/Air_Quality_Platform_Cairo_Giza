import os
from superset.app import create_app
app=create_app()
with app.app_context():
    sm=app.appbuilder.sm
    if not sm.find_user(username='admin'):
        user=sm.add_user('admin','Local','Admin','admin@example.invalid',sm.find_role('Admin'),os.environ['SUPERSET_ADMIN_PASSWORD'])
        if not user: raise SystemExit('Superset admin creation failed')
