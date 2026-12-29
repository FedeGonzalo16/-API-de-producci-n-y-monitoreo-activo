class DataError(ValueError):
    """El dataset o las referencias no tienen una estructura válida"""

class ToolQueryError(ValueError):
    """La consulta no se puede resolver con los datos disponibles"""

class ExecutionError(Exception):
    """No se pudo completar la ejecución del orquestador"""
