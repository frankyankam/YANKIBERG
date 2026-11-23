FROM spark:4.2.0-scala2.13-java17-python3-ubuntu

USER root
ENV PIP_BREAK_SYSTEM_PACKAGES=1
RUN pip3 install --no-cache-dir pandas==2.3.3 pyarrow==25.0.1 protobuf==7.36.2
RUN mkdir -p /opt/spark/ivy /opt/spark/checkpoints && chown -R 185:185 /opt/spark/ivy /opt/spark/checkpoints
USER spark