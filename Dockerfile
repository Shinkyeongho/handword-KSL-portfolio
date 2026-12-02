FROM apache/spark:4.0.1@sha256:acfe7e06e95dd13aa32ee03c464766900d52fba15f58e421f8e1213ec041bb94
USER root
RUN python3 -m pip install --no-cache-dir \
    kafka-python==3.0.13 pymongo==4.18.3 psutil==7.2.2 dnspython==2.8.0
USER 185
