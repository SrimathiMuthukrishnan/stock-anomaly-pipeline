FROM eclipse-temurin:11-jre-jammy

# Install Python
RUN apt-get update && \
    apt-get install -y python3 python3-pip && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Install Python dependencies
COPY requirements.txt .
RUN pip3 install --no-cache-dir -r requirements.txt

# Copy application code
COPY processor.py .

# Make script executable
RUN chmod +x processor.py

CMD ["python3", "processor.py"]
