FROM python:3.12-slim AS service
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
COPY shared/ shared/
ARG SERVICE
COPY ${SERVICE}/ service/
USER 10001:10001
CMD ["python", "-m", "service.main"]

FROM service AS console
COPY --from=onboarding cross-account-onboarding.md /app/service/public/onboarding.md

FROM service AS runtime
