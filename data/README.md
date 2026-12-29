# Datos de práctica

Las series ALFA y BETA son ficticias: contienen 30 cierres por sesión diaria y no representan activos reales. Las fechas son etiquetas consecutivas de la simulación, no un calendario bursátil real.

Los tres documentos de references son apuntes locales preparados para esta práctica con conceptos de las entregas RAG anteriores. No son resultados de una búsqueda web ni se presentan como fuentes externas verificadas. El investigador los consulta mediante una base SQLite local con búsqueda FTS5.

El RSI usa suavizado de Wilder. Para series planas se define RSI=50. Los períodos predeterminados son RSI14 y SMA20; la variación compara primer y último cierre. Los importes y resultados se calculan con Decimal y se redondean a dos decimales al devolverlos.
