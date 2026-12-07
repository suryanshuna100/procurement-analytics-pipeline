try:
    from delta import configure_spark_with_delta_pip
    print("delta-spark installed")
except ImportError:
    print("no delta")