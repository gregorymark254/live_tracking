FROM python:3.10

WORKDIR /live_tracking

COPY requirements.txt requirements.txt

RUN pip install -r requirements.txt

COPY . ./
