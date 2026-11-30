web: env MALLOC_ARENA_MAX=2 gunicorn flask_app:app --workers 1 --threads 6 --timeout 120 --graceful-timeout 30 --max-requests 1000 --max-requests-jitter 100
