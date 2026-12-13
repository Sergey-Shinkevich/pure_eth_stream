FROM ubuntu:latest
LABEL authors="Sergey_Shinkevich"

ENTRYPOINT ["top", "-b"]