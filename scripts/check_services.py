import asyncio
from urllib.parse import urlsplit, urlunsplit
import httpx
from redis.asyncio import Redis
from app.settings import load_settings

# Comprueba dependencias reales sin enviar tareas ni llamar al proveedor del modelo
async def check_services() -> bool:
    settings = load_settings()
    client = Redis.from_url(settings.redis_url.get_secret_value(), socket_connect_timeout=3, socket_timeout=3)
    results = []
    try:
        await client.ping()
        commands = await client.execute_command("COMMAND", "INFO", "JSON.SET", "FT.SEARCH")
        available = len(commands) == 2 and all(commands.values()) if isinstance(commands, dict) else all(commands)
        results.append(bool(available))
        print("Redis con JSON y Search: " + ("OK" if available else "FALTAN MÓDULOS"))
    except Exception as error:
        results.append(False)
        print(f"Redis: NO DISPONIBLE ({type(error).__name__})")
    finally:
        await client.aclose()
    endpoint = urlsplit(settings.phoenix_collector_endpoint)
    dashboard = urlunsplit((endpoint.scheme, endpoint.netloc, "/", "", ""))
    async with httpx.AsyncClient(timeout=5) as http:
        for name, url in [("Phoenix HTTP", dashboard), ("API y conexión Redis", "http://127.0.0.1:8000/ready")]:
            try:
                response = await http.get(url, follow_redirects=True)
                response.raise_for_status()
                results.append(True)
                print(name + ": OK")
            except Exception as error:
                results.append(False)
                print(f"{name}: NO DISPONIBLE ({type(error).__name__})")
    print("Esta comprobación no verifica ingestión de trazas, costos ni el proceso worker")
    return all(results)

if __name__ == "__main__":
    try:
        raise SystemExit(0 if asyncio.run(check_services()) else 1)
    except (ValueError, KeyboardInterrupt):
        print("Revisá la configuración o volvé a ejecutar la comprobación")
        raise SystemExit(1)
