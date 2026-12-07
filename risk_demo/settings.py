import os

# These defaults are for the local demo. Deployments supply their connection settings.
SECRET_KEY = os.getenv("DJANGO_SECRET_KEY", "local-risk-integration-demo")
INSTALLED_APPS = ["risk"]
DEFAULT_AUTO_FIELD = "django.db.models.BigAutoField"
USE_TZ = True
DATABASES = {
    "default": {
        "ENGINE": "django.db.backends.postgresql",
        "NAME": os.getenv("POSTGRES_DB", "risk"),
        "USER": os.getenv("POSTGRES_USER", "risk"),
        "PASSWORD": os.getenv("POSTGRES_PASSWORD", "risk"),
        "HOST": os.getenv("POSTGRES_HOST", "127.0.0.1"),
        "PORT": os.getenv("POSTGRES_PORT", "5432"),
        "OPTIONS": {
            "connect_timeout": 3,
            "keepalives_idle": 5,
            "keepalives_interval": 2,
            "keepalives_count": 2,
            "tcp_user_timeout": 8000,
            "options": "-c statement_timeout=3000 -c lock_timeout=1500",
        },
    }
}

LOGGING = {
    "version": 1,
    "disable_existing_loggers": False,
    "formatters": {"worker": {"format": "%(asctime)s %(levelname)s %(name)s %(message)s"}},
    "handlers": {"console": {"class": "logging.StreamHandler", "formatter": "worker"}},
    "loggers": {"risk": {"handlers": ["console"], "level": "INFO", "propagate": False}},
}
