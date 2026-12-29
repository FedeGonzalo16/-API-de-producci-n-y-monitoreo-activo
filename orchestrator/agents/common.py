import json
from uuid import uuid4
from langchain_core.messages import ToolMessage
from langchain_core.tools import BaseTool
from orchestrator.core.errors import ToolQueryError
from orchestrator.core.schemas import Contract

# Ejecuta la herramienta y guarda qué devolvió
async def use_tool(tool: BaseTool, arguments: Contract) -> tuple[dict, dict]:
    args = arguments.model_dump(mode="json")
    message: ToolMessage = await tool.ainvoke({
        "type": "tool_call", "id": uuid4().hex, "name": tool.name, "args": args,
    })
    try:
        result = json.loads(str(message.content))
    except json.JSONDecodeError:
        result = {"message": str(message.content)}
    # Guardamos lo que devolvió la herramienta para poder seguir el recorrido en la traza
    observation = {"tool": tool.name, "arguments": args, "status": message.status, "result": result}
    if message.status == "error":
        raise ToolQueryError(str(result.get("message", "La herramienta no pudo completar la consulta.")))
    return result, observation
