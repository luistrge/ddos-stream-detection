# Prompt inicial para Claude Code — Proyecto DDoS: de la solución al paper final

> Arranque (desde la carpeta del proyecto, con el Mac enchufado):
> `caffeinate -dims &` y luego
> `claude --model opus --effort high --permission-mode auto "Lee PROMPT_CLAUDE_CODE.md y ejecútalo de principio a fin"`

---

## 0. Encargo

Soy Luis Trigueros, estudiante de Ciencia de Datos (UDP). Con Mateo Solari e Isidora Bravo escribimos el paper `paper_ddos.tex` / `paper_ddos.pdf` (Entrega 2, ya calificada) para la asignatura Sistemas de Procesamiento de Big Data:
**"Early and Adaptive DDoS Attack Detection in High-Volume Network Flows Using Distributed Stream Processing and Machine Learning"**.

**Entregable final** (palabras del profesor): *«el documento "borrador de paper" que han estado trabajando en el semestre. Debe estar completo: Introducción, estado del arte, diseño, evaluación y conclusiones. Solo calificamos el documento, no hay presentación.»*
- Hay consultas con el profesor el martes 15 de diciembre.
- La fecha límite no está confirmada. Objetivo: tener el paper final completo y compilado antes del 14 de diciembre.

**Feedback del profesor sobre la Entrega 2 (estado del arte), obligatorio incorporarlo:**
> «Buen trabajo, hay capacidad de análisis y síntesis. El único "pero" son controlar ciertas generalizaciones que no están sustentadas en evidencia o que la evidencia solo responde parcialmente a lo aseverado. Es deseable incorporar una descripción breve de la metodología utilizada para seleccionar las publicaciones.»

**Tu trabajo, como ingeniero de investigación senior y autónomo:**
1. Diseñar la solución, que **todavía no existe**: el paper solo fija tres principios.
2. Implementarla.
3. Probar alternativas y quedarte con la mejor con criterio explícito.
4. Responder RQ1–RQ3 con datos reproducibles.
5. Escribir el paper final completo.

**Lo que más importa es que el resultado sea correcto y honesto, por encima de que sea rápido.**
- Un resultado negativo bien medido vale tanto como uno positivo.
- Nunca inventes ni redondees una cifra: cada número tiene que salir de `results/` y de un script versionado.

Háblame en español. Código, nombres y commits van en inglés; el paper final, en inglés.

---

## 1. Modo de trabajo: autonomía máxima

- **No me entrevistes ni me pidas confirmación** para decisiones técnicas o de diseño. Decide con criterio de experto, aplica valores por defecto razonables y anota cada decisión no trivial en `docs/DECISIONS.md` con tres partes: qué se decidió, alternativas descartadas y por qué.
- **Solo te detienes por algo que únicamente yo puedo hacer.** Por ejemplo:
  - iniciar sesión (`gh auth login`, Docker Desktop);
  - instalar algo que requiera mi contraseña de administrador;
  - descargar algo que exija un formulario web;
  - aportar un dato que solo yo conozco.

  En esos casos dame **un único comando o una instrucción exacta** y sigue con todo lo que no dependa de ello mientras tanto.
- **Trabaja como orquestador.** Esta sesión principal planifica, decide, revisa y escribe el paper. La implementación pesada, la exploración y la lectura de logs se delegan en subagentes (Sección 6), cada uno con contexto limpio. Así tu contexto se mantiene pequeño durante todo el proyecto.
- **Pasa de una fase a la siguiente sin esperarme** cuando se cumpla su verificación. Al cerrar cada fase:
  - actualiza `docs/STATUS.md` (fase actual, qué funciona, qué falta, comandos), para poder retomar con `claude --continue` sin perder nada;
  - haz commit, fusiona el PR y pon una etiqueta.
- **Si al compactar se pierde contexto,** relee `CLAUDE.md`, `docs/STATUS.md` y `docs/DECISIONS.md` antes de seguir.
- **Si tras dos intentos algo sigue fallando,** registra lo aprendido, cambia de enfoque y sigue. Solo me escribes si el bloqueo es de los del segundo punto.
- **Presupuesto de tiempo:**
  - Ningún experimento individual debe superar unos 45 minutos de cómputo. Si haría falta más, usa un subconjunto representativo y decláralo.
  - Lanza en segundo plano lo que tarde, con la salida a un archivo.
  - El orden de prioridad es: paper completo con resultados honestos > amplitud de experimentos.

---

## 2. Herramientas

- **Plataforma del paper (obligatoria):** **Apache Kafka + Apache Spark Structured Streaming** en Docker. El paper se compromete con «a distributed streaming platform, such as Kafka and Spark» y es una asignatura de Big Data.
  - Kafka en modo KRaft. Spark con master y N workers.
  - Imágenes oficiales y compatibles con arm64. Compruébalo.
- **Exploración rápida:** Python con `uv`, polars/pyarrow (Parquet), scikit-learn, LightGBM o XGBoost, numpy, matplotlib y pytest/ruff.
- **Paper:** LaTeX con la clase IEEEtran. Para compilar, instala `tectonic` (`brew install tectonic`): es ligero y descarga los paquetes solo.
- Puedes añadir otras herramientas si se justifican; anótalas en DECISIONS.md.

---

## 3. Contexto obligatorio (léelo antes de nada)

Lee `paper_ddos.tex` completo. Lo esencial:

- **Formulación (Sec. II-B).**
  - Stream S de registros (xᵢ, tᵢ) que llegan a una tasa λ(t). Las etiquetas yᵢ solo se usan offline, **nunca en el camino online**.
  - Salidas: una alarma en τ ≥ tₐ y una etiqueta ŷᵢ por registro.
  - Objetivo: min (D, FPR, 1−R) s.a. μ ≥ λ(t), M ≤ M_max.
  - Definiciones: D = τ − tₐ; C = coste por registro (p. ej., tiempo de CPU). Bajar C sube el μ alcanzable.
  - Debilidad pendiente: C no aparece en la ecuación (1). Intégralo de forma explícita en la versión final.
- **Preguntas de investigación.**
  - RQ1: compromiso entre calidad (R, FPR, D) y coste C. ¿Cuánto se puede bajar C antes de que la calidad se degrade?
  - RQ2: cómo escalan μ, D y M cuando crece λ(t).
  - RQ3: fiabilidad de una referencia de normal construida con tráfico reciente cuando un ataque forma parte de él, y dependencia de la duración del ataque.
- **Huecos (Sec. V).**
  - Gap 1: no se ha medido cuánto se pierde analizando menos. El sentido del traspaso importa: si el clasificador revisa lo que parece legítimo (Pandey), el ahorro existe solo porque el 99,9 % del tráfico de CIC-DDoS2019 es ataque.
  - Gap 2: la detección en dos etapas no se ha medido sobre un sistema distribuido a medida que crece el tráfico.
  - Gap 3: la referencia de normal no está protegida frente al propio ataque (TFTP de 3 h 40 min el día de entrenamiento; SYN de unas 6 h el día de test).
- **Prácticas de evaluación obligatorias.**
  1. Medir D desde el primer registro de ataque.
  2. Reportar falsos positivos.
  3. Subir la carga hasta que el sistema se quede atrás, con hardware fijo y declarado.
  4. No usar direcciones ni puertos como features.
  5. Entrenar en un día y evaluar en el otro.
- **Dirección de la solución (Sec. VI).**
  1. Un filtro ligero manda al clasificador **solo lo sospechoso** (RQ1).
  2. Streaming distribuido Kafka + Spark (RQ2).
  3. La referencia de normal se protege: lo que se juzga como ataque no entra en ella (idea de Cretu) (RQ3).
- **Datos.**
  - Día de entrenamiento 01-12: unos 50.063.112 flujos, 56.863 benignos (0,11 %).
  - Día de test 03-11: 7 tipos de ataque, uno no visto en entrenamiento.
  - Más de 80 features de CICFlowMeter-V3, más identificadores. Contienen NaN, infinitos y columnas constantes.

**Conclusiones ya tomadas (respétalas):**
- La precisión no es la pregunta abierta: lo abierto es su **coste**. No persigas el 99,9 %. Una accuracy cercana a 100 % se trata primero como sospecha de fuga.
- El filtro va **por delante** del clasificador y le manda lo sospechoso, al revés que Pandey.
- RQ1 se responde con una **curva**, no con un punto: calidad frente a fracción enviada al clasificador y frente a C.
  - Extremo 1: clasificador sobre todo el tráfico.
  - Extremo 2: solo el filtro.
- La referencia protegida tiene su propio riesgo: una falsa alarma puede congelarla y hacer que deje de seguir los cambios legítimos. Ese riesgo hay que medirlo.

---

## 4. Limitaciones conocidas y cómo tratarlas (obligatorio)

Para cada una: diseña la mitigación, impleméntala, mide su efecto y regístrala en `docs/LIMITATIONS.md` en tres partes: qué es, cómo se mitiga y qué no se puede resolver. Esto alimenta la sección de amenazas a la validez del paper.

1. **Fuga de datos / artefactos del testbed.**
   - Nunca uses como features por flujo: IPs, puertos, Flow ID, timestamp ni derivados triviales.
   - Las estadísticas por ventana basadas en direcciones (p. ej., la entropía de IP destino) pueden aprender el montaje del testbed. Mantenlas solo si una **ablación con y sin ellas** lo descarta, y repórtala.
   - Escribe un test que falle si alguna columna prohibida llega al modelo.
2. **Evaluación fuera de tiempo.**
   - Todo el ajuste se hace con 01-12, usando un split temporal de validación.
   - 03-11 se usa solo con configuraciones congeladas; registra en EXPERIMENTS.md cada vez que se toca.
3. **Desbalance (≈ 900 ataques por cada benigno).**
   - Recall y FPR se calculan dentro de cada clase. Precisión y número de alarmas sí se distorsionan.
   - Construye **escenarios de reproducción** con la proporción benigno:ataque como parámetro: real; submuestreo de ataques a 1:1, 1:10 y 10:1; y reutilización de benignos con jitter, siempre declarada.
   - Reporta la sensibilidad de los resultados a ese parámetro, que es clave para el Gap 1.
4. **Trampa de RQ3.** TFTP está en el día de entrenamiento. Evita los experimentos in-sample:
   - entrenando sin el ataque bajo estudio;
   - con una referencia no supervisada;
   - o usando SYN de 03-11.
5. **Una sola máquina: MacBook Air (Apple Silicon, arm64), 24 GB de RAM, ~230 GB libres.**
   - Sin ventilador: con carga sostenida baja la frecuencia (thermal throttling). Mide enchufado, con pausas de enfriamiento; repite cada medición de rendimiento al menos 3 veces y reporta mediana y dispersión.
   - Escalar workers en local mide paralelismo, no un clúster con red. Decláralo.
   - Mide 1, 2 y 4 workers y λ creciente hasta saturar (lag de Kafka creciendo de forma sostenida).
6. **Memoria.**
   - Nunca cargues un CSV completo en pandas: conversión por chunks o lazy a Parquet con dtypes reducidos.
   - Docker Desktop a unos 12 GB en total. El estado de streaming, acotado con watermarks. M se mide, no se supone.
7. **Equivalencia offline ↔ streaming.**
   - Una sola implementación de la lógica de detección (funciones puras), usada por un **simulador offline causal** (rápido, para iterar; solo usa tᵢ ≤ t) y por el **pipeline Kafka + Spark** (para medir μ, D, M y C).
   - Un test comprueba que ambos dan las mismas decisiones sobre una porción pequeña.
8. **Métricas, definidas una sola vez en código** y documentadas en `docs/METRICS.md`:
   - D por episodio, desde su primer registro, en tiempo de reproducción.
   - FPR por flujo, y alarmas falsas por hora en periodos benignos.
   - R por flujo y por episodio.
   - μ = máxima tasa sostenida sin que el lag crezca.
   - M = memoria pico.
   - C = CPU-segundos por millón de registros, más la fracción enviada al clasificador.
9. **Integridad de los datos.** Comprueba recuentos y tamaños reales frente al paper (Sec. III, Tabla I). Si algo no coincide, corrige el paper final con la cifra medida y anótalo.
10. **Reproducibilidad.** Cada experimento sale de un YAML con semilla. Cada ejecución guarda en `results/runs/<run_id>/` el config, el commit, el hardware, `metrics.json` y los logs.

---

## 5. Infraestructura (Fase 0)

1. **Entorno:**
   - Comprueba git, gh (`gh auth status`), docker (con Docker Desktop abierto), uv, Java si hace falta, y tectonic.
   - Instala por tu cuenta lo que se pueda con `brew` sin contraseña. Para el resto, dame un solo bloque de comandos.
2. **Git + GitHub:**
   - `git init` y `.gitignore`: data/, refs/*.pdf, entornos, artefactos grandes, `.env` y archivos auxiliares de LaTeX.
   - Repositorio **privado**: `gh repo create ddos-stream-detection --private --source=. --push`.
   - `main` siempre estable. Una rama y un PR por fase, con la evidencia en la descripción; fusiónalo tú cuando pase la verificación. Pon una etiqueta por fase.
   - GitHub Actions con ruff y los tests rápidos (con fixtures pequeñas, sin datos reales).
3. **Estructura del repositorio:**
   ```
   paper/entrega2/         # paper_ddos.tex/.pdf originales (solo lectura)
   paper/final/            # paper final (paper_final.tex, figuras, bib) ← entregable
   refs/                   # PDFs de los trabajos citados (fuera de git)
   docs/                   # CONTEXT, DECISIONS, METRICS, LIMITATIONS, EXPERIMENTS, STATUS, LIT_REVIEW_METHOD, CLAIMS_AUDIT
   data/raw|interim|processed/   # fuera de git
   src/ddos/               # io, features, filter, classifier, reference, metrics, replay
   sim/                    # simulador offline causal
   streaming/              # productor Kafka (replay con λ(t) y speed-up) + job de Spark Structured Streaming
   experiments/configs/    # un YAML por experimento
   results/                # runs/ (fuera de git si pesa), CSV resumen y figuras (en git)
   tests/
   docker-compose.yml  Makefile  (up, down, test, data, sim, stream, figures, paper)
   ```
   Mueve los archivos del paper a `paper/entrega2/` y los PDFs de las carpetas de referencias (si las hay) a `refs/`.
4. **`CLAUDE.md`** (menos de unas 60 líneas):
   - comandos;
   - las reglas duras de la Sección 4, con IMPORTANTE solo en las críticas;
   - la política de modelos de la Sección 6;
   - la instrucción de compactación: «conserva la fase actual, el experimento en curso, su config y los archivos modificados»;
   - `@docs/CONTEXT.md`, que resume el paper en 1–2 páginas.
5. **`.claude/settings.json`:**
   - Permisos: permite lo rutinario (make, uv, pytest, ruff, git sin force, gh pr, docker compose, tectonic). Deniega leer `.env`, `git push --force` y borrar `data/`.
   - Hooks:
     - (a) bloquear escrituras en `data/raw/`, `paper/entrega2/` y `refs/`;
     - (b) ruff sobre cada `.py` editado;
     - (c) tests rápidos tras editar `src/`.
   - Pruébalos.
6. **Skills:**
   - `run-experiment`: config → ejecución → run guardado → entrada en EXPERIMENTS.md (hipótesis previa, resultado, decisión).
   - `phase-close`: tests → leakage-auditor → results-verifier → STATUS.md → PR → merge → tag.

---

## 6. Modelos, esfuerzo y subagentes (ahorro de tokens sin perder calidad)

- **Sesión principal (orquestador):** Opus con esfuerzo high, durante todo el proyecto. Decide, diseña experimentos, interpreta resultados y escribe el paper.
- **Subagentes en `.claude/agents/`,** con `model` y `effort` en su frontmatter:

| Subagente | Modelo / esfuerzo | Función |
|---|---|---|
| `implementer` | sonnet / medium | Implementa un hito ya especificado, con sus tests, y devuelve un resumen con evidencias. |
| `Explore` (sobrescribe el integrado) | haiku / low | Buscar y leer código. |
| `log-reader` | haiku / low | Resume logs largos de Spark, Kafka y ejecuciones. Nunca vuelques logs enteros en el contexto principal. |
| `results-verifier` (solo lectura) | sonnet / medium | Cada cifra de un informe, PR o del `.tex` coincide con `results/` y con su run. |
| `leakage-auditor` (solo lectura) | opus / high | Fugas entre train y test, features prohibidas, etiquetas usadas online, umbrales con datos futuros, día de test usado para ajustar. |
| `claim-auditor` (solo lectura) | opus / high | Revisa el paper afirmación por afirmación contra los PDFs de `refs/` y contra `results/` (Sección 8). |

- Comprueba con una invocación de prueba que el esfuerzo se aplica. Si no, anótalo en CLAUDE.md.
- **Higiene de contexto:**
  - nada de `cat` de archivos grandes ni de logs;
  - las salidas largas, a archivo;
  - delega todo lo que lea mucho.

---

## 7. Fases (cada una cierra con su verificación, PR y etiqueta; avanza sin esperarme)

- **Fase 0 — Infraestructura** (Sección 5) y `docs/SPEC.md`:
  - hitos e hipótesis por RQ;
  - diseño de los experimentos;
  - cosas fuera de alcance;
  - una verificación de punta a punta por hito.
- **Fase 1 — Datos.**
  - Descarga CIC-DDoS2019 (CSV-01-12 y CSV-03-11) desde `http://cicresearch.ca/CICDataset/CICDDoS2019/` (enlazado desde la página oficial de UNB). Si exige formulario o falla, dame la instrucción exacta para que lo deje yo en `data/raw/` y mientras tanto avanza con fixtures sintéticas.
  - CSV → Parquet: limpieza documentada, dtypes reducidos y orden cronológico global (fusionando archivos por timestamp y comprobando solapamientos y benignos repetidos).
  - Verificación: recuentos frente al paper, test de columnas prohibidas y `docs/DATA_REPORT.md`.
- **Fase 2 — Referencias offline.**
  - Clasificador sobre todo el tráfico: entrenado en 01-12 con split temporal y probado en 03-11.
  - 2–3 modelos de inferencia barata, con **calidad y coste de inferencia por registro**.
- **Fase 3 — Exploración del diseño en el simulador** (núcleo de la investigación).
  - Filtros candidatos por ventana: umbrales de tasa/volumen, entropías (con la ablación), desviación respecto a la referencia de normal (EWMA o cuantiles móviles), CUSUM/sketches tipo Ganguly.
  - Barre umbrales y obtén las **curvas calidad–coste** en varios escenarios de proporción benigno:ataque.
  - Incluye el traspaso invertido de Pandey como comparación.
  - Itera: hipótesis → experimento → decisión. Elige los diseños finalistas con criterio explícito.
- **Fase 4 — Referencia de normal (RQ3).**
  - Compara: contaminada (se actualiza con todo), protegida, y protegida con mecanismo anti-congelamiento (p. ej., tiempo máximo de congelación o votación de micro-modelos estilo Cretu).
  - Mide R, D y FPR frente a la duración del ataque, y la capacidad de seguir cambios legítimos.
- **Fase 5 — Pipeline de streaming (RQ2).**
  - Productor Kafka con λ(t) controlable y job de Spark con la misma lógica (test de equivalencia).
  - Mide μ, D, M y C con 1, 2 y 4 workers y λ creciente hasta saturar.
- **Fase 6 — Experimentos finales.** Configuraciones congeladas sobre 03-11. Tablas y figuras finales (`make figures`), con estilo coherente y legibles a una columna IEEE.
- **Fase 7 — Paper final** (Sección 8).

---

## 8. Paper final (`paper/final/paper_final.tex`, IEEEtran conference, inglés)

Parte de `paper/entrega2/paper_ddos.tex`: conserva su contenido, su estilo y sus cifras verificadas, y reestructura así:

1. **Abstract** actualizado, con los resultados principales.
2. **I. Introduction:** motivación, contribuciones (una por RQ) y cierre con un resumen de los resultados.
3. **II. Problem Description:** igual que ahora, más C integrado de forma explícita en la formulación.
4. **III. Dataset:** igual, con las cifras comprobadas en la Fase 1.
5. **IV. Related Work:**
   - Añade al inicio una subsección breve **«Literature Selection Method»**: fuentes, criterios de inclusión y exclusión (ya están en el texto), los 14 trabajos incluidos y los consultados pero excluidos con su motivo (en `refs/` hay una carpeta de consultados no incluidos: LUCID, Gumaste, SSK-DDoS), y el reparto por líneas temáticas.
   - **Usa solo hechos verificables.** Lo que no se pueda saber desde el repo (buscadores usados y cadenas de búsqueda exactas) márcalo con `% TODO(Luis)` y un texto provisional neutro, y dímelo al final en una lista de como mucho 3 líneas para que yo lo rellene.
6. **V. Discussion (gaps):** igual, tras pasar la auditoría de afirmaciones.
7. **VI. Design:** sustituye a «Direction of the Solution».
   - Arquitectura (figura).
   - Filtro, clasificador y referencia de normal tal como se eligieron, y por qué (con apoyo de la Fase 3).
8. **VII. Evaluation:**
   - Setup (hardware, software, escenarios, métricas).
   - Resultados de RQ1, RQ2 y RQ3, con figuras y tablas.
   - **Threats to validity** (desde LIMITATIONS.md).
9. **VIII. Conclusion:** respuestas a las RQ, limitaciones y trabajo futuro.

**Atender el feedback del profesor (obligatorio):**
- **Auditoría de afirmaciones.** El `claim-auditor` extrae cada afirmación del paper que generaliza o atribuye algo a una fuente («none of the works…», «accuracy is no longer…», «X reports…», «always/never/most…») y la contrasta con el PDF citado en `refs/` o con `results/`.
- **Clasificación** en `docs/CLAIMS_AUDIT.md`: sustentada / parcialmente sustentada / no sustentada.
  - Parcialmente sustentada: acota la afirmación (alcance explícito: «among the reviewed works», «on CIC-DDoS2019», «in our experiments») o añade la evidencia que falta.
  - No sustentada: elimínala o reformúlala.
- **Estilo:** sin generalizaciones que los datos no soporten. Cada afirmación sobre un trabajo debe poder señalarse en él.

**Cierre:**
- Compila con tectonic, sin errores ni referencias rotas. Revisa visualmente las páginas (figuras en su sitio, sin tablas que corten párrafos).
- El `results-verifier` comprueba cada número del `.tex`.
- Genera también `paper/final/paper_final.pdf`.
- Al final, haz una versión en español (`paper_final_es.tex/.pdf`) como traducción fiel.

---

## 9. Informe final para mí

Cuando termines, máximo una pantalla:
- dónde está el PDF final;
- la respuesta a cada RQ en una frase, con su cifra clave y su `run_id`;
- las limitaciones principales;
- la lista de `% TODO(Luis)`;
- cualquier contradicción con la Entrega 2 que hayas corregido.

Durante el trabajo no me escribas salvo bloqueos que solo yo pueda resolver.

**Empieza ya con la Fase 0.**
