# 文件：demo_event_cursor.py
import asyncio


class Run:
    """一份缓存 + 一个唤醒铃，所有连接共享。"""

    def __init__(self):
        self.events = []           # 已产生的事件
        self.finished = False
        self.changed = asyncio.Event()


def publish(run, event):
    run.events.append(event)
    run.changed.set()              # 叫醒所有在 wait 的连接


async def consume(run, name, cursor):
    """cursor = 这条连接下一条要读的位置。"""
    got = []
    while True:
        if cursor < len(run.events):
            got.append(run.events[cursor])
            cursor += 1
            continue
        if run.finished:
            break
        run.changed.clear()        # 先复位：不清就一直 True，wait 立刻返回空转
        await run.changed.wait()
    print(f"{name}: {got}")


async def main():
    run = Run()
    c1 = asyncio.create_task(consume(run, "连接1", 0))
    await asyncio.sleep(0)                 # 让连接1 先挂上
    publish(run, "thinking")
    publish(run, "message_delta")
    c2 = asyncio.create_task(consume(run, "连接2（中途进来）", 1))
    await asyncio.sleep(0)
    publish(run, "message")
    run.finished = True
    run.changed.set()                      # 收尾也要叫醒，否则读端永远等
    await asyncio.gather(c1, c2)


if __name__ == "__main__":
    asyncio.run(main())