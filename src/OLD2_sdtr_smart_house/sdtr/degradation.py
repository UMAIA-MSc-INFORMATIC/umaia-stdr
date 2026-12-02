import random,time
class Degrader:
    def __init__(self,name,spec,seed): self.name=name; self.spec=spec; self.rng=random.Random(seed)
    def apply(self,sleep=True):
        delay=max(0,round(self.spec["base_delay_ms"]+self.rng.uniform(-self.spec["jitter_ms"],self.spec["jitter_ms"])))
        dropped=self.rng.random()<self.spec["loss_probability"]
        if sleep and delay: time.sleep(delay/1000)
        return delay,dropped
