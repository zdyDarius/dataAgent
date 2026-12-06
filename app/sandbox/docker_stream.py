# 文件：app/sandbox/docker_stream.py
"""Docker exec 输出流清理。"""

import errno


def close_exec_stream(stream: object) -> None:
    """关闭 Docker exec 流及其底层 HTTP 响应。"""
    close_stream = getattr(stream, "close", None)
    try:
        if callable(close_stream):
            close_stream()
    except OSError as exc:
        # 输出读完后 socket 可能已断开，无需再次 shutdown。
        # ENOTCONN = socket 已经断开，这种情况当成功；其它 OSError 才是真错误
        if exc.errno != errno.ENOTCONN:
            raise
    except Exception:
        # SSH 协议下 docker-py 的 CancellableStream.close 直接抛 DockerException
        # ——paramiko channel 没法 shutdown socket，docker-py 在这条路径上写死了；
        # 此时输出已读完、不追究，连接回收由 finally 里的 _response.close() 兜底
        pass
    finally:
        # 即使流关闭失败，也释放底层 HTTP 响应。
        # docker-py 的 exec 流对象把 requests 的 Response 放在私有属性 _response 上，
        # 不关它这条连接不会回池，跑几百次执行就会耗尽连接
        response = getattr(stream, "_response", None)
        close_response = getattr(response, "close", None)
        if callable(close_response):
            close_response()
