# Proyecto de Big Data e Inteligencia de Negocios para la Recaudación Tributaria Municipal

## 1. Descripción del proyecto

Este proyecto desarrolla una solución de procesamiento de datos e Inteligencia de Negocios aplicada a la recaudación tributaria de la Municipalidad Provincial de Moyobamba.

La solución integra procesos ETL mediante Python y Apache Spark (PySpark), mecanismos de validación de calidad de datos y herramientas de visualización con Power BI. Su finalidad es transformar los datos originales en información estructurada que facilite el análisis de la recaudación municipal.

Asimismo, se realizaron experimentos para evaluar el rendimiento del procesamiento con PySpark y Pandas, así como el comportamiento de las visualizaciones de Power BI.

## 2. Objetivos

- Extraer y procesar información de recaudación tributaria municipal.
- Limpiar, estandarizar y validar los datos.
- Aplicar transformaciones para mejorar la calidad y consistencia de la información.
- Proteger los identificadores de contribuyentes mediante técnicas de transformación con SHA-256.
- Almacenar los datos procesados en formato Parquet.
- Desarrollar un dashboard interactivo en Power BI.
- Evaluar el rendimiento de las herramientas de procesamiento mediante experimentos controlados.

## 3. Tecnologías utilizadas

| Tecnología | Aplicación |
|---|---|
| Python 3.14.5 | Desarrollo de scripts y procesos de datos |
| Apache Spark | Motor de procesamiento |
| PySpark 4.2.0 | Transformación y procesamiento distribuido |
| Pandas | Procesamiento y comparación de rendimiento |
| Java | Entorno de ejecución de Spark |
| Power BI | Modelado, análisis y visualización |
| CSV | Formato de datos de entrada y resultados experimentales |
| Parquet | Almacenamiento de datos procesados |
| Git y GitHub | Control de versiones y colaboración |

Alcance tecnológico

El proyecto se desarrolló utilizando Python, PySpark, Pandas y Power BI. No se implementaron scripts SQL ni consultas mediante un sistema gestor de bases de datos relacional, ya que el procesamiento y la transformación de los datos se realizaron directamente mediante los scripts de Python y Apache Spark.

El almacenamiento de los datos procesados se realizó en formato Parquet, mientras que Power BI se utilizó para el modelado y la visualización de la información.

## 4. Estructura del proyecto

```text
GRUPO-2-BASE-DE-DATOS-Y-BIG-DATA-/
│
├── BD_BIG_DATA_IA/
│   ├── data/
│   │   ├── raw/
│   │   └── processed/
│   ├── docs/
│   ├── pipeline_ETL.py
│   ├── pruebaspark.py
│   ├── requirements.txt
│   └── README.md
│
├── pipeline_ETL.py
├── exportar_bi.py
├── validar_calidad.py
├── validar_recaudacion.py
│
├── experimento_02.py
├── medir_02.py
├── experimento_03.py
│
├── EXP02_resultados.csv
├── EXP03_resultados.csv
└── .gitignore
```

*La estructura representa la organización de los componentes identificados en el repositorio. Los archivos de datos y el dashboard pueden mantenerse en ubicaciones externas cuando corresponda.*

## 5. Fuente de datos

Los datos utilizados provienen del portal de Datos Abiertos del Perú, correspondientes a los pagos de arbitrios municipales de la Municipalidad Provincial de Moyobamba.

**Fuente oficial:**

https://www.datosabiertos.gob.pe/dataset/pagos-de-arbitrios-municipales-%E2%80%93-municipalidad-provincial-de-moyobamba

Los archivos originales se utilizan como entrada para los procesos de transformación y validación. Su almacenamiento y redistribución deben respetar las condiciones de uso de la fuente.

## 6. Proceso ETL

El proceso ETL comprende las siguientes etapas:

1. **Extracción:** lectura de los datos originales desde archivos CSV.
2. **Transformación:** limpieza de registros, estandarización de columnas, normalización de descripciones tributarias y validación de importes y fechas.
3. **Protección de identificadores:** aplicación de SHA-256 al código del contribuyente, según las reglas implementadas en el proceso.
4. **Carga:** generación de archivos estructurados en formato Parquet, organizados según el año tributario.

## 7. Resultados del procesamiento

Como resultado del proceso de preparación y validación se obtuvo:

- Registros originales: 278,646.
- Registros válidos procesados: 278,499.
- Recaudación total analizada: S/ 756,022.67.
- Contribuyentes identificados mediante el indicador correspondiente: 7,563.

Los resultados constituyen la base de información utilizada para el análisis y la construcción de visualizaciones en Power BI.

## 8. Experimentos de rendimiento

El proyecto incluye experimentos orientados a evaluar el comportamiento de las herramientas y soluciones desarrolladas.

| Experimento | Descripción | Archivo de resultados |
|---|---|---|
| EXP-01 | Evaluación del rendimiento de visualizaciones en Power BI | Evidencias de medición BI |
| EXP-02 | Evaluación del procesamiento de un volumen ampliado mediante PySpark | `EXP02_resultados.csv` |
| EXP-03 | Comparación de rendimiento entre Pandas y PySpark | `EXP03_resultados.csv` |

Los experimentos permiten analizar tiempos de ejecución y comportamiento bajo las condiciones de prueba establecidas.

## 9. Dashboard de Inteligencia de Negocios

El proyecto incorpora un dashboard desarrollado en Power BI para analizar la recaudación tributaria municipal.

Entre los principales indicadores y visualizaciones se encuentran:

- Recaudación total.
- Cantidad de contribuyentes.
- Registros procesados.
- Evolución de la recaudación por periodo.
- Distribución según descripción tributaria.
- Filtros para explorar la información por año y otros criterios disponibles en el modelo.

El dashboard permite consultar los resultados de manera interactiva y facilita la interpretación de los datos procesados.

## 10. Requisitos previos

Para ejecutar los procesos se requiere:

- Python 3.14.5.
- Java compatible con la versión instalada de Spark.
- PySpark 4.2.0.
- Pandas.
- Dependencias indicadas en `requirements.txt`.
- Entorno configurado para ejecutar Apache Spark.

En Windows pueden requerirse herramientas adicionales de Hadoop, como `winutils.exe`, dependiendo de la configuración del entorno.

## 11. Instalación y ejecución

### 11.1 Clonar el repositorio

```bash
git clone https://github.com/Arrobas21/GRUPO-2-BASE-DE-DATOS-Y-BIG-DATA-.git
```

Ingresar al directorio:

```bash
cd GRUPO-2-BASE-DE-DATOS-Y-BIG-DATA-
```

### 11.2 Crear un entorno virtual

En Windows:

```bash
py -m venv .venv
```

Activar el entorno:

```powershell
.\.venv\Scripts\Activate.ps1
```

### 11.3 Instalar dependencias

```bash
py -m pip install -r BD_BIG_DATA_IA/requirements.txt
```

### 11.4 Preparar los datos

Colocar el archivo CSV de entrada en la ruta que espera el script ETL. Verificar previamente las rutas y los nombres de archivo definidos en la configuración del proceso.

### 11.5 Ejecutar los procesos

Los scripts principales se encuentran en el repositorio:

- `pipeline_ETL.py`: proceso de extracción, transformación y carga.
- `validar_calidad.py`: validación de calidad de datos.
- `validar_recaudacion.py`: comprobaciones de recaudación.
- `exportar_bi.py`: preparación y exportación de datos para Power BI.
- `experimento_02.py` y `medir_02.py`: experimento de procesamiento con PySpark.
- `experimento_03.py`: comparación de rendimiento entre Pandas y PySpark.

Los comandos de ejecución deben realizarse desde la ubicación correspondiente y utilizando las rutas configuradas en cada script.

## 12. Documentación y evidencias

El repositorio contiene archivos de código fuente, resultados experimentales y documentación relacionada con el desarrollo del proyecto.

**Repositorio GitHub:**

https://github.com/Arrobas21/GRUPO-2-BASE-DE-DATOS-Y-BIG-DATA-/tree/main

## 13. Control de versiones

GitHub se utiliza para administrar las versiones del proyecto, registrar modificaciones y conservar el historial de contribuciones de los integrantes durante las diferentes etapas de desarrollo.
