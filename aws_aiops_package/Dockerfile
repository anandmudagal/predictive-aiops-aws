# Lambda container image for Predictive AIOps processor
FROM public.ecr.aws/lambda/python:3.11

# Install Python dependencies into /var/task (Lambda working dir)
COPY requirements.txt ./
RUN python -m pip install --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt -t .

# Add function code
COPY processor.py ./

# Set the handler
CMD ["processor.lambda_handler"]
