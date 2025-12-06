"""Setup configuration for modules package.

This module contains the setup configuration for the e2e-data-products package,
including package metadata and dependencies.
"""

from setuptools import setup, find_packages

setup(
    name="idata",
    version="0.1",
    packages=find_packages(),
    install_requires=[
        line.strip()
        for line in open("requirements.txt")
        if line.strip() and not line.startswith("#")
    ],
)
