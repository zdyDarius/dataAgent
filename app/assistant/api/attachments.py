# 文件：app/assistant/api/attachments.py
"""会话产物下载路由。"""

import mimetypes
from pathlib import Path
from urllib.parse import quote
from uuid import UUID

from fastapi import APIRouter
from fastapi.responses import Response

from app.assistant.api.dependencies import AttachmentServiceDep
from app.identity.api.dependencies import CurrentUserDep

router = APIRouter(tags=["attachment"])


@router.get("/get")
async def api_get_attachment(
    conversation_id: UUID,
    f_path: str,
    service: AttachmentServiceDep,
    current_user: CurrentUserDep,
) -> Response:
    """下载会话工作区里的附件文件。

    接口：附件下载
    路径：GET /api/v1/chat/attachment/get（成功 200，文件字节流）
    请求参数：conversation_id 会话 id、f_path 容器内路径（都是查询参数）
              请求头 X-User-ID
    响应数据：Response{文件字节}；Content-Type 按扩展名猜，
              Content-Disposition 带编码后的文件名
    步骤：
      1. service.download 校验归属并读文件
      2. 猜 Content-Type，猜不到用 application/octet-stream
      3. filename*=UTF-8'' 编码中文名，否则下载是百分号串
    """
    user_id = current_user.id
    content = await service.download(user_id, conversation_id, f_path)
    # filename*=UTF-8'' 是 RFC 5987 的写法：中文文件名必须这样编码，
    # 否则浏览器下载下来是一串百分号
    media_type, _ = mimetypes.guess_type(f_path)
    return Response(
        content=content,
        media_type=media_type or "application/octet-stream",
        headers={
            "Content-Disposition": (
                f"attachment; filename*=UTF-8''{quote(Path(f_path).name)}"
            )
        },
    )