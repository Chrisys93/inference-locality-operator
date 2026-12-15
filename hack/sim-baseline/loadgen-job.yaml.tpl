# Filled in by run-baseline.sh (envsubst): one Job per phase.
apiVersion: batch/v1
kind: Job
metadata:
  name: ${JOB}
  namespace: ilo-sim
spec:
  backoffLimit: 0
  ttlSecondsAfterFinished: 600
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: loadgen
          image: python:3.13.1-slim
          imagePullPolicy: IfNotPresent
          command: ["python", "-I", "/app/loadgen.py"]
          env:
            - { name: TARGET, value: "${TARGET}" }
            - { name: ARM, value: "${ARM}" }
            - { name: WORKLOAD, value: "${WORKLOAD}" }
            - { name: REQUESTS, value: "${REQUESTS}" }
            - { name: CONCURRENCY, value: "${CONCURRENCY}" }
            - { name: SEED, value: "${SEED}" }
            - { name: HOT_OFFSET, value: "${HOT_OFFSET}" }
            - { name: MODEL, value: "${MODEL}" }
            - { name: MAX_TOKENS, value: "${MAX_TOKENS}" }
            - { name: RATE, value: "${RATE}" }
            - { name: PROMPTS, value: "${PROMPTS}" }
            - { name: LAYOUT, value: "${LAYOUT}" }
            - { name: WORDING, value: "${WORDING}" }
            - { name: PREAMBLE_WORDS, value: "${PREAMBLE_WORDS}" }
            - { name: DOC_WORDS, value: "${DOC_WORDS}" }
            - { name: CONTEXT_HEADER, value: "${CONTEXT_HEADER}" }
            - { name: DOCS, value: "${DOCS}" }
            - { name: ZIPF_S, value: "${ZIPF_S}" }
            - { name: ZIPF_Q, value: "${ZIPF_Q}" }
            - { name: ARRIVAL_CV, value: "${ARRIVAL_CV}" }
          volumeMounts:
            - { name: app, mountPath: /app }
          resources:
            requests: { cpu: 200m, memory: 64Mi }
            limits: { memory: 256Mi }
      volumes:
        - name: app
          configMap: { name: loadgen }
