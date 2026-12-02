"""Optional standalone processor; the Web Controller starts its own processor."""
import argparse,time
from .core import load
from .processor import Processor
p=argparse.ArgumentParser();p.add_argument('--config',default='config/core.yaml')
def main():
    args=p.parse_args();processor=Processor(load(args.config));print('PROCESSOR_READY',flush=True)
    try:
        while True:time.sleep(1)
    except KeyboardInterrupt:pass
    finally:processor.close()
if __name__=='__main__':main()
