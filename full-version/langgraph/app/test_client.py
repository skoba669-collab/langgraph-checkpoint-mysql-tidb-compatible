import logging
from typing import Any
from uuid import uuid4
import httpx
import warnings  # 用于处理 deprecated 警告

from a2a.client import A2ACardResolver, A2AClient
from a2a.types import (
    AgentCard,
    MessageSendParams,
    SendMessageRequest,
    SendStreamingMessageRequest,
)
from a2a.utils.constants import (
    AGENT_CARD_WELL_KNOWN_PATH,
    EXTENDED_AGENT_CARD_PATH,
)


async def main() -> None:
    # 配置日志
    logging.basicConfig(level=logging.INFO)
    logger = logging.getLogger(__name__)

    # 服务端基础地址（注意：与__main__.py中的端口保持一致）
    base_url = 'http://127.0.0.1:8080'

    async with httpx.AsyncClient(timeout=120.0) as httpx_client:
        # 初始化卡片解析器
        resolver = A2ACardResolver(
            httpx_client=httpx_client,
            base_url=base_url,
        )

        # 获取代理卡片
        final_agent_card_to_use: AgentCard | None = None
        try:
            logger.info(f'获取公共代理卡片: {base_url}{AGENT_CARD_WELL_KNOWN_PATH}')
            _public_card = await resolver.get_agent_card()
            logger.info('成功获取公共代理卡片:')
            logger.info(_public_card.model_dump_json(indent=2, exclude_none=True))
            final_agent_card_to_use = _public_card
            logger.info('\n使用公共代理卡片初始化客户端')

            # 尝试获取扩展卡片
            if _public_card.supports_authenticated_extended_card:
                try:
                    logger.info(f'\n尝试获取扩展卡片: {base_url}{EXTENDED_AGENT_CARD_PATH}')
                    auth_headers_dict = {'Authorization': 'Bearer dummy-token-for-extended-card'}
                    _extended_card = await resolver.get_agent_card(
                        relative_card_path=EXTENDED_AGENT_CARD_PATH,
                        http_kwargs={'headers': auth_headers_dict},
                    )
                    logger.info('成功获取扩展代理卡片:')
                    logger.info(_extended_card.model_dump_json(indent=2, exclude_none=True))
                    final_agent_card_to_use = _extended_card
                    logger.info('\n使用扩展代理卡片初始化客户端')
                except Exception as e_extended:
                    logger.warning(f'获取扩展卡片失败: {e_extended}，将使用公共卡片', exc_info=True)
            else:
                logger.info('\n公共卡片不支持扩展卡片，继续使用公共卡片')

        except Exception as e:
            logger.error(f'获取公共卡片失败: {e}', exc_info=True)
            raise RuntimeError('无法获取公共代理卡片，无法继续') from e

        # 初始化客户端，处理 deprecated 警告
        with warnings.catch_warnings():
            warnings.filterwarnings("ignore", category=DeprecationWarning, message="A2AClient is deprecated")
            client = A2AClient(
                httpx_client=httpx_client, 
                agent_card=final_agent_card_to_use
            )
        logger.info('A2AClient 初始化成功')

        # 多轮对话测试（优先测试这个）
        logger.info('\n--- 发送多轮请求 ---')
        try:
            # 第一轮：明确触发工具调用
            first_query = "How much is 10 USD in INR?"
            first_payload: dict[str, Any] = {
                'message': {
                    'role': 'user',
                    'parts': [{'kind': 'text', 'text': first_query}],
                    'message_id': uuid4().hex,
                },
            }
            first_request = SendMessageRequest(
                id=str(uuid4()),
                params=MessageSendParams(**first_payload),
            )
            first_response = await client.send_message(first_request)
            logger.info('第一轮响应:')
            print(first_response.model_dump(mode='json', exclude_none=True))

            # 提取上下文ID（关键）
            task_id = first_response.root.result.id
            context_id = first_response.root.result.context_id
            if not context_id:
                logger.error("未获取到context_id，多轮对话无法继续")
                return
            logger.info(f"第一轮context_id: {context_id}，task_id: {task_id}")

            # 第二轮：使用相同context_id继续对话
            second_query = "What about 20 USD to INR?"
            second_payload: dict[str, Any] = {
                'message': {
                    'role': 'user',
                    'parts': [{'kind': 'text', 'text': second_query}],
                    'message_id': uuid4().hex,
                    'task_id': task_id,
                    'context_id': context_id,  # 关键：传递相同的context_id
                },
            }
            second_request = SendMessageRequest(
                id=str(uuid4()),
                params=MessageSendParams(** second_payload),
            )
            second_response = await client.send_message(second_request)
            logger.info('第二轮响应:')
            print(second_response.model_dump(mode='json', exclude_none=True))

        except Exception as e:
            logger.error(f'多轮请求失败: {e}', exc_info=True)

        # 单轮消息请求
        logger.info('\n--- 发送单轮请求 ---')
        send_message_payload: dict[str, Any] = {
            'message': {
                'role': 'user',
                'parts': [{'kind': 'text', 'text': 'how much is 10 USD in INR?'}],
                'message_id': uuid4().hex,
            },
        }
        request = SendMessageRequest(
            id=str(uuid4()),
            params=MessageSendParams(**send_message_payload)
        )

        try:
            response = await client.send_message(request)
            logger.info('单轮请求响应:')
            print(response.model_dump(mode='json', exclude_none=True))
        except Exception as e:
            logger.error(f'单轮请求失败: {e}', exc_info=True)

        # 流式请求
        logger.info('\n--- 发送流式请求 ---')
        streaming_request = SendStreamingMessageRequest(
            id=str(uuid4()),
            params=MessageSendParams(** send_message_payload)
        )

        try:
            stream_response = client.send_message_streaming(streaming_request)
            async for chunk in stream_response:
                print(chunk.model_dump(mode='json', exclude_none=True))
        except Exception as e:
            logger.error(f'流式请求失败: {e}', exc_info=True)


if __name__ == '__main__':
    import asyncio
    asyncio.run(main())