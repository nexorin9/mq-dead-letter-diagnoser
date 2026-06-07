"""Setup script for mq-dead-letter-diagnoser.

This setup.py provides backward compatibility with older pip versions.
For modern installations, pyproject.toml is preferred.
"""
from setuptools import setup, find_packages
import os

# Read README for long description
readme_path = os.path.join(os.path.dirname(__file__), "README.md")
with open(readme_path, "r", encoding="utf-8") as f:
    long_description = f.read()

setup(
    name="mq-dead-letter-diagnoser",
    version="0.1.0",
    description="死信队列自动诊断引擎 - 读取 RabbitMQ/Kafka 死信消息，按规则自动归因",
    long_description=long_description,
    long_description_content_type="text/markdown",
    author="MQ DLQ Team",
    python_requires=">=3.9",
    packages=find_packages(where="src"),
    package_dir={"": "src"},
    install_requires=[
        "pika>=1.3.0",
        "kafka-python>=2.0.2",
        "rich>=13.0.0",
        "click>=8.1.0",
        "pyyaml>=6.0",
    ],
    extras_require={
        "dev": [
            "pytest>=7.0.0",
            "pytest-cov>=4.0.0",
        ],
    },
    entry_points={
        "console_scripts": [
            "mq-dlq=cli.main:cli",
        ],
    },
    classifiers=[
        "Development Status :: 4 - Beta",
        "Intended Audience :: Developers",
        "License :: OSI Approved :: MIT License",
        "Operating System :: OS Independent",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
        "Topic :: Software Development :: Libraries :: Python Modules",
    ],
    license="MIT",
)