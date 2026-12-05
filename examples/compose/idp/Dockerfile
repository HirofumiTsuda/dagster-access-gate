FROM python:3.13-slim
RUN pip install --no-cache-dir "pyjwt[crypto]==2.15.1"
COPY idp.py /idp.py
# The keys go to a volume that the gate reads, so the user must be able to write there.
RUN useradd -r -u 10003 idp && mkdir /keys && chown idp /keys
USER 10003
EXPOSE 9000
CMD ["python", "/idp.py"]
