#### cinnamon toast crunch

mapreduce in rust.

```bash
# start coordinator
cinnamon toast --addr 0.0.0.0:7878 \
  --n-reduce 5 --timeout 30 \
  --output-dir ./output \
  --mapper ./mapper.py --reducer ./reducer.py \
  ./input/

# start workers on worker machines
cinnamon crunch --addr coordinator-ip:7878
```

mappers and reducers are execs that read stdin, write stdout. one `key\tvalue` per line.

```python
# mapper.py
import sys
for line in sys.stdin:
    for word in line.split():
        print(f"{word}\t1")
```

```python
# reducer.py
import sys
key = next(sys.stdin).strip()
values = [line.strip() for line in sys.stdin]
print(sum(int(v) for v in values))
```

you can chain jobs by feeding output into the next round like so:

```bash
# r1 counting words
cinnamon toast --addr 0.0.0.0:7878 \
  --n-reduce 5 --timeout 30 \
  --output-dir ./round1 \
  --mapper ./mapper1.py --reducer ./reducer1.py \
  ./input/

# r2 sorting words by frequency
cinnamon toast --addr 0.0.0.0:7878 \
  --n-reduce 1 --timeout 30 \
  --output-dir ./round2 \
  --mapper ./mapper2.py --reducer ./reducer2.py \
  ./round1/
```
