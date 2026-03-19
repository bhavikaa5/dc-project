from setuptools import setup, find_packages

setup(
    name="dfs",
    version="1.0.0",
    description="Fault-Tolerant Distributed File Storage System",
    packages=find_packages(),
    python_requires=">=3.10",
    install_requires=["pyyaml>=6.0", "flask>=3.0"],
    entry_points={
        "console_scripts": [
            "dfs-master=dfs.master.server:main",
            "dfs-storage=dfs.storage.server:main",
            "dfs-client=dfs.client.cli:main",
            "dfs-web=dfs.web.app:main",
        ],
    },
)
