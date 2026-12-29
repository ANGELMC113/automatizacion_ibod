# Configuración de Jupyter Lab en Docker. En local, sin Docker, no se usa

c = get_config()  # noqa: F821 # type: ignore

c.ServerApp.ip = "0.0.0.0"
c.ServerApp.port = 8888
c.ServerApp.open_browser = False

# Detrás de Nginx, en /jupyter/
c.ServerApp.base_url = "/jupyter/"
c.ServerApp.allow_remote_access = True
c.ServerApp.trust_xheaders = True

# Sin token ni contraseña: Authelia ya autentica y este puerto no se publica
c.IdentityProvider.token = ""

# Carpetas visibles: config, data y src
c.ServerApp.root_dir = "/app"

# Borrar es definitivo. Con la papelera, los archivos seguirían ocupando disco en carpetas ocultas
c.FileContentsManager.delete_to_trash = False

# Cierra los notebooks sin actividad durante 1 hora, para liberar memoria. Los archivos no se pierden
    # Comprobar kernels inactivos cada 5 minutos
c.MappingKernelManager.cull_idle_timeout = 3600
c.MappingKernelManager.cull_interval = 300
