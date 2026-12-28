# Runs once a day, after the files have landed. The cells above hold the checker, and ROOT is the lakehouse.
def files_in(folder):
    found = []
    for item in notebookutils.fs.ls(folder):
        found += files_in(item.path) if item.isDir else [item.path]
    return found


spark.conf.set("spark.sql.shuffle.partitions", 8)  # the deliveries are small, so 200 parts only cost time
contracts = [Contract("\n".join(x.value for x in spark.read.text(p).collect())) for p in files_in(f"{ROOT}/Files/contracts")]
store = Store(spark, f"{ROOT}/Tables", {c.source: c for c in contracts})
show(store.run(files_in(f"{ROOT}/Files/landing")))
store.publish()
