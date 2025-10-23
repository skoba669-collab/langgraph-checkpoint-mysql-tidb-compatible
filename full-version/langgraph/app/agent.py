import os
from collections.abc import AsyncIterable
from typing import Any, Literal
import logging
import re
import asyncio

import httpx
from langchain_core.messages import AIMessage, ToolMessage
from langchain_core.tools import tool
from langchain_google_genai import ChatGoogleGenerativeAI
from langchain_openai import ChatOpenAI
from langgraph.checkpoint.mysql.aio import AIOMySQLSaver
from langgraph.prebuilt import create_react_agent
from pydantic import BaseModel
from langchain_core.pydantic_v1 import BaseModel, Field  # 若用 v1 版本
# 或 from pydantic import BaseModel, Field（若用原生 pydantic）
from langchain_core.load.serializable import Serializable  # 关键：导入序列化基类

# -------------------------- 1. 全局配置与日志 --------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

DB_URI = "mysql://root:@localhost:4000/agent_checkpoints?autocommit=True"
# DB_URI = "mysql://root:123456@localhost:3306/agent_checkpoint?autocommit=True"
checkpointer = None


# -------------------------- 2. 异步检查点初始化 --------------------------
async def init_checkpointer():
    """异步初始化检查点"""
    global checkpointer
    
    if checkpointer is None:
        try:
            # 使用异步上下文管理器，但在应用生命周期内保持连接
            checkpointer = await _create_persistent_checkpointer()
            # await checkpointer.setup()
            logger.info("Checkpointer initialized successfully (AIOMySQLSaver)")
        except Exception as e:
            logger.error(f"Failed to initialize checkpointer: {str(e)}", exc_info=True)
            raise


async def _create_persistent_checkpointer():
    """创建持久检查点器"""
    import aiomysql
    
    # 解析连接参数
    conn_params = AIOMySQLSaver.parse_conn_string(DB_URI)
    
    # 创建持久连接
    connection = await aiomysql.connect(**conn_params, autocommit=True)
    
    # 直接实例化 AIOMySQLSaver
    return AIOMySQLSaver(conn=connection)


async def close_checkpointer():
    """关闭检查点连接"""
    global checkpointer
    if checkpointer:
        # 注意：这里需要手动关闭底层连接
        # 由于 AIOMySQLSaver 没有公开连接属性，我们可能需要重新设计
        logger.info("Checkpointer closed")
        checkpointer = None


# -------------------------- 3. 汇率工具 --------------------------
# 初始化日志器（若已有全局日志配置，可直接复用）
logger = logging.getLogger("app.agent.exchange")

@tool
def get_exchange_rate(
    currency_from: str = 'USD',
    currency_to: str = 'EUR',
    currency_date: str = 'latest',
):
    """获取货币汇率（调用Frankfurter API）"""
    # 1. 记录请求参数（排查参数是否正确）
    logger.info(
        "发起汇率查询请求",
        extra={
            "currency_from": currency_from,
            "currency_to": currency_to,
            "currency_date": currency_date,
            "api_url": f"https://api.frankfurter.app/{currency_date}"
        }
    )
    
    try:
        # 发起API请求
        response = httpx.get(
            f'https://api.frankfurter.app/{currency_date}',
            params={'from': currency_from, 'to': currency_to},
            timeout=10
        )
        
        # 2. 记录接口响应状态和原始内容（排查接口返回是否正常）
        logger.debug(
            "汇率API返回响应",
            extra={
                "status_code": response.status_code,
                "response_text": response.text[:500],  # 只记录前500字符，避免日志过长
                "currency_from": currency_from,
                "currency_to": currency_to
            }
        )
        
        # 抛出自带HTTP错误（如400参数错误、429限流、500服务器错误）
        response.raise_for_status()
        
        # 解析JSON响应
        data = response.json()
        logger.info("成功获取汇率数据，准备返回：%s", data)
        logger.info("成功获取汇率数据response：%s", response)
        # 3. 检查响应格式（排查是否缺少关键字段）
        if 'rates' not in data:
            error_msg = "API返回格式错误，缺少'rates'字段"
            logger.error(
                error_msg,
                extra={"response_data": data, "currency_from": currency_from, "currency_to": currency_to}
            )
            return {'error': error_msg}
        
        # 4. 记录成功获取的汇率数据（确认数据正确）
        logger.info(
            "成功获取汇率数据",
            extra={
                "currency_from": currency_from,
                "currency_to": currency_to,
                "rate": data['rates'].get(currency_to, '未知'),
                "date": data.get('date', 'latest')
            }
        )
        return data

    except httpx.HTTPError as e:
        # 记录HTTP相关错误（如网络超时、状态码错误）
        error_msg = f"API请求失败: {str(e)}"
        logger.error(
            error_msg,
            extra={
                "currency_from": currency_from,
                "currency_to": currency_to,
                "error_detail": str(e),
                "status_code": e.response.status_code if hasattr(e, 'response') else None
            }
        )
        return {'error': error_msg}
    
    except ValueError as e:
        # 记录JSON解析错误（如接口返回非JSON格式）
        error_msg = f"API返回无效JSON: {str(e)}"
        logger.error(
            error_msg,
            extra={
                "currency_from": currency_from,
                "currency_to": currency_to,
                "response_text": response.text[:500] if 'response' in locals() else '无响应内容'
            }
        )
        return {'error': error_msg}
    
    except Exception as e:
        # 记录其他未知错误
        error_msg = f"工具执行异常: {str(e)}"
        logger.error(
            error_msg,
            extra={
                "currency_from": currency_from,
                "currency_to": currency_to,
                "error_detail": str(e)
            },
            exc_info=True  # 打印详细堆栈信息，方便定位代码问题
        )
        return {'error': error_msg}


# -------------------------- 4. 响应格式定义 --------------------------
class ResponseFormat(Serializable):
    """智能体响应格式（状态+消息）"""
    # 修复序列化警告：用 json_schema_extra 指定排除，而非直接 exclude
    lc_id: list[str] = Field(
        default=["app", "agent", "ResponseFormat"],
        json_schema_extra={'exclude': True}  # 适配 Pydantic v2 序列化规则
    )
    status: Literal['input_required', 'completed', 'error'] = 'input_required'
    message: str

# -------------------------- 5. 货币智能体（核心） --------------------------
class CurrencyAgent:
    SYSTEM_INSTRUCTION = (
        '你是货币兑换专用助手，仅使用"get_exchange_rate"工具回答汇率相关问题。\n'
        '1. 若用户未提供"兑换源货币"、"兑换目标货币"，需询问补充（如："请问你想将哪种货币兑换成哪种货币？"）。\n'
        '2. 若用户询问非汇率问题，需礼貌拒绝（如："抱歉，我仅能协助货币兑换相关查询，无法回答其他话题。"）。\n'
        '3. 使用工具获取汇率后，需计算具体金额（如10 USD = ? INR），并明确告知用户汇率日期（如"最新汇率"或具体日期）。'
    )

    def __init__(self):
        # 简化初始化 - 在第一次使用时初始化检查点
        self._checkpointer_initialized = False
        self._model_initialized = False
        self._graph_initialized = False
        
        # 延迟初始化模型和图
        self.model = None
        self.tools = [get_exchange_rate]
        self.graph = None

    async def _ensure_initialized(self):
        """确保智能体已初始化"""
        if not self._checkpointer_initialized:
            await self._init_checkpointer_async()
        
        if not self._model_initialized:
            self._init_model()
        
        if not self._graph_initialized:
            self._init_graph()

    async def _init_checkpointer_async(self):
        """异步初始化检查点"""
        global checkpointer
        if checkpointer is None:
            await init_checkpointer()
        self._checkpointer_initialized = True

    def _init_model(self):
        """初始化模型"""
        model_source = os.getenv('model_source', 'google')
        if model_source == 'google':
            self.model = ChatGoogleGenerativeAI(model='gemini-2.0-flash')
        else:
            self.model = ChatOpenAI(
                model=os.getenv('TOOL_LLM_NAME'),
                openai_api_key=os.getenv('API_KEY', 'EMPTY'),
                openai_api_base=os.getenv('TOOL_LLM_URL'),
                temperature=0,
            )
        self._model_initialized = True

    def _init_graph(self):
        """初始化图"""
        if checkpointer is None:
            raise RuntimeError("Checkpointer not initialized!")
        
        if self.model is None:
            raise RuntimeError("Model not initialized!")
        
        self.graph = create_react_agent(
            model=self.model,
            tools=self.tools,
            checkpointer=checkpointer,
            prompt=self.SYSTEM_INSTRUCTION,
            response_format=("structured_response", ResponseFormat),
        )
        self._graph_initialized = True
        logger.info("CurrencyAgent graph initialized successfully")

    async def stream(self, query: str, context_id: str) -> AsyncIterable[dict[str, Any]]:
        # 确保智能体已初始化
        await self._ensure_initialized()
        
        inputs = {'messages': [('user', query)]}
        config = {
            "configurable": {
                "thread_id": context_id,
            }
        }

        try:
            logger.info(f"Stream start: query={query}, context_id={context_id}")

            # 新增：跟踪已处理的 ToolMessage，避免重复
            processed_tool_call_ids = set()
            has_tool_result = False
            tool_result = None
            
            async for item in self.graph.astream(inputs, config, stream_mode='values'):
                messages = item.get('messages', [])
                if not messages:
                    continue
                last_msg = messages[-1]

                # 1. 捕获工具调用请求，记录调用ID
                if isinstance(last_msg, AIMessage) and last_msg.tool_calls:
                    for tool_call in last_msg.tool_calls:
                        if tool_call['id'] not in processed_tool_call_ids:
                            processed_tool_call_ids.add(tool_call['id'])
                            logger.info(f"触发工具调用：{tool_call['name']}，参数：{tool_call['args']}")
                    yield {
                        'is_task_complete': False,
                        'require_user_input': False,
                        'content': '正在查询最新汇率...',
                        'status': 'tool_calling'
                    }
                
                # 2. 捕获 ToolMessage，更新到 inputs（确保后续流程能读取）
                elif isinstance(last_msg, ToolMessage) and last_msg.tool_call_id not in processed_tool_call_ids:
                    processed_tool_call_ids.add(last_msg.tool_call_id)
                    logger.info(f"收到工具返回结果：{last_msg.content}")
                    
                    # 保存工具结果，用于后续处理
                    has_tool_result = True
                    tool_result = last_msg.content
                    
                    # 将 ToolMessage 加入 inputs，确保 state 能记录
                    inputs['messages'].append(last_msg)
                    yield {
                        'is_task_complete': False,
                        'require_user_input': False,
                        'content': '正在计算兑换结果...',
                        'status': 'tool_processing'
                    }

            # 3. 如果有工具结果但状态为空，需要重新执行图处理
            if has_tool_result:
                logger.info("检测到工具结果，重新执行图处理以更新状态")
                
                # 重新执行图处理，让LangGraph处理工具结果
                try:
                    # 使用更新后的inputs重新执行图
                    final_state = await self.graph.ainvoke(inputs, config)
                    structured_resp = final_state.get('structured_response')
                    messages = final_state.get('messages', [])
                    
                    logger.info(f"重新执行后的状态消息：{[msg.content for msg in messages if msg and hasattr(msg, 'content')]}")
                    
                    # 处理重新执行后的状态
                    if isinstance(structured_resp, ResponseFormat):
                        match structured_resp.status:
                            case 'input_required':
                                yield {
                                    'is_task_complete': False,
                                    'require_user_input': True,
                                    'content': structured_resp.message,
                                    'status': 'input_required'
                                }
                            case 'error':
                                yield {
                                    'is_task_complete': False,
                                    'require_user_input': False,
                                    'content': f'错误: {structured_resp.message}',
                                    'status': 'error'
                                }
                            case 'completed':
                                yield {
                                    'is_task_complete': True,
                                    'require_user_input': False,
                                    'content': structured_resp.message,
                                    'status': 'completed'
                                }
                            case _:
                                yield {
                                    'is_task_complete': False,
                                    'require_user_input': True,
                                    'content': '未知响应状态，请重试',
                                    'status': 'unknown_status'
                                }
                    else:
                        # 如果模型仍然没有生成响应，基于工具结果构造响应
                        logger.warning("模型未生成响应，基于工具结果构造响应")
                        if isinstance(tool_result, dict) and 'rates' in tool_result:
                            rate = tool_result['rates'].get('INR', '未知')
                            base_currency = tool_result.get('base', 'USD')
                            date = tool_result.get('date', '最新')
                            
                            response_message = f"根据{date}汇率，1 {base_currency} = {rate} INR。请提供具体兑换金额。"
                            yield {
                                'is_task_complete': False,
                                'require_user_input': True,
                                'content': response_message,
                                'status': 'input_required'
                            }
                        else:
                            yield {
                                'is_task_complete': False,
                                'require_user_input': True,
                                'content': '未能获取有效响应，请重试',
                                'status': 'invalid_response'
                            }
                except Exception as e:
                    logger.error(f"重新执行图处理失败: {str(e)}", exc_info=True)
                    yield {
                        'is_task_complete': False,
                        'require_user_input': False,
                        'content': f'处理失败: {str(e)}',
                        'status': 'error'
                    }
            else:
                # 4. 获取最终响应（原始逻辑）
                final_response = await self._get_final_response(config)
                yield final_response

        except Exception as e:
            error_msg = f"处理失败: {str(e)}"
            logger.error(error_msg, exc_info=True)
            yield {
                'is_task_complete': False,
                'require_user_input': False,
                'content': error_msg,
                'status': 'error',
                'error': str(e)
            }
        finally:
            logger.info(f"Stream end: query={query}, context_id={context_id}")
            # 确保智能体已初始化
            await self._ensure_initialized()
            
            inputs = {'messages': [('user', query)]}
            config = {
                "configurable": {
                    "thread_id": context_id,
                }
            }

            try:
                logger.info(f"Stream start: query={query}, context_id={context_id}")
            # 新增：跟踪已处理的 ToolMessage，避免重复
                processed_tool_call_ids = set()
                has_tool_result = False
                tool_result = None
                # 新增：跟踪已处理的 ToolMessage，避免重复
                processed_tool_call_ids = set()
                async for item in self.graph.astream(inputs, config, stream_mode='values'):
                    messages = item.get('messages', [])
                    if not messages:
                        continue
                    last_msg = messages[-1]

                    # 1. 捕获工具调用请求，记录调用ID
                    if isinstance(last_msg, AIMessage) and last_msg.tool_calls:
                        for tool_call in last_msg.tool_calls:
                            if tool_call['id'] not in processed_tool_call_ids:
                                processed_tool_call_ids.add(tool_call['id'])
                                logger.info(f"触发工具调用：{tool_call['name']}，参数：{tool_call['args']}")
                        yield {
                            'is_task_complete': False,
                            'require_user_input': False,
                            'content': '正在查询最新汇率...',
                            'status': 'tool_calling'
                        }
                    
                    # 2. 捕获 ToolMessage，更新到 inputs（确保后续流程能读取）
                    elif isinstance(last_msg, ToolMessage) and last_msg.tool_call_id not in processed_tool_call_ids:
                        processed_tool_call_ids.add(last_msg.tool_call_id)
                        logger.info(f"收到工具返回结果：{last_msg.content}")
                        # 保存工具结果，用于后续处理
                        has_tool_result = True
                        tool_result = last_msg.content

                        # 将 ToolMessage 加入 inputs，确保 state 能记录
                        inputs['messages'].append(last_msg)
                        yield {
                            'is_task_complete': False,
                            'require_user_input': False,
                            'content': '正在计算兑换结果...',
                            'status': 'tool_processing'
                        }

                # 3. 获取最终响应
                final_response = await self._get_final_response(config)
                yield final_response

            except Exception as e:
                error_msg = f"处理失败: {str(e)}"
                logger.error(error_msg, exc_info=True)
                yield {
                    'is_task_complete': False,
                    'require_user_input': False,
                    'content': error_msg,
                    'status': 'error',
                    'error': str(e)
                }
            finally:
                logger.info(f"Stream end: query={query}, context_id={context_id}")

    async def _get_final_response(self, config: dict) -> dict[str, Any]:
        try:
            current_state = await self.graph.aget_state(config)
            structured_resp = current_state.values.get('structured_response')
            logger.info(f"current_state值为：{current_state}")
            logger.info(f"当前 state 中的结构化响应：{structured_resp}")
            
            # 1. 先正确获取 state 中的 messages（工具结果存在这里）
            messages = current_state.values.get('messages', [])  # 默认为空列表，避免 None
            
            # 正确打印 messages，用 get 避免 msg 为 None
            logger.info(f"当前 state 中的消息：{[msg.content for msg in messages if msg and hasattr(msg, 'content')]}")
            
            # 2. 检查是否有工具调用结果 - 修复类型检测逻辑
            tool_messages = [msg for msg in messages if isinstance(msg, ToolMessage)]
            if tool_messages:
                # 如果有工具消息，检查最后一个工具调用的结果
                last_tool_msg = tool_messages[-1]
                logger.info(f"检测到工具消息：{last_tool_msg.content}")
                
                # 如果工具成功执行但模型没有生成最终响应，手动构造响应
                if isinstance(structured_resp, ResponseFormat):
                    # 正常处理 ResponseFormat
                    match structured_resp.status:
                        case 'input_required':
                            return {
                                'is_task_complete': False,
                                'require_user_input': True,
                                'content': structured_resp.message,
                                'status': 'input_required'
                            }
                        case 'error':
                            return {
                                'is_task_complete': False,
                                'require_user_input': False,
                                'content': f'错误: {structured_resp.message}',
                                'status': 'error'
                            }
                        case 'completed':
                            return {
                                'is_task_complete': True,
                                'require_user_input': False,
                                'content': structured_resp.message,
                                'status': 'completed'
                            }
                        case _:
                            return {
                                'is_task_complete': False,
                                'require_user_input': True,
                                'content': '未知响应状态，请重试',
                                'status': 'unknown_status'
                            }
                else:
                    # 工具成功但模型未生成响应，检查工具结果
                    try:
                        tool_result = last_tool_msg.content
                        if isinstance(tool_result, dict) and 'rates' in tool_result:
                            # 工具返回了有效汇率数据，但模型没有处理
                            rate = tool_result['rates'].get('INR', '未知')
                            base_currency = tool_result.get('base', 'USD')
                            date = tool_result.get('date', '最新')
                            
                            # 构造一个合理的响应
                            response_message = f"根据{date}汇率，1 {base_currency} = {rate} INR。请提供具体兑换金额。"
                            return {
                                'is_task_complete': False,
                                'require_user_input': True,
                                'content': response_message,
                                'status': 'input_required'
                            }
                        elif isinstance(tool_result, dict) and 'error' in tool_result:
                            # 工具执行出错
                            return {
                                'is_task_complete': False,
                                'require_user_input': False,
                                'content': f'汇率查询失败: {tool_result["error"]}',
                                'status': 'error'
                            }
                    except Exception as tool_e:
                        logger.error(f"处理工具结果时出错: {str(tool_e)}")
            
            # 3. 如果没有工具消息或处理失败，检查 structured_resp
            if not isinstance(structured_resp, ResponseFormat):
                logger.warning(f"structured_resp 不是 ResponseFormat 类型: {type(structured_resp)} - {structured_resp}")
                return {
                    'is_task_complete': False,
                    'require_user_input': True,
                    'content': '未能获取有效响应，请重试',
                    'status': 'invalid_response'
                }

            # 4. 正常处理 ResponseFormat
            match structured_resp.status:
                case 'input_required':
                    return {
                        'is_task_complete': False,
                        'require_user_input': True,
                        'content': structured_resp.message,
                        'status': 'input_required'
                    }
                case 'error':
                    return {
                        'is_task_complete': False,
                        'require_user_input': False,
                        'content': f'错误: {structured_resp.message}',
                        'status': 'error'
                    }
                case 'completed':
                    return {
                        'is_task_complete': True,
                        'require_user_input': False,
                        'content': structured_resp.message,
                        'status': 'completed'
                    }
                case _:
                    return {
                        'is_task_complete': False,
                        'require_user_input': True,
                        'content': '未知响应状态，请重试',
                        'status': 'unknown_status'
                    }

        except Exception as e:
            logger.error(f"获取最终响应失败: {str(e)}", exc_info=True)
            return {
                'is_task_complete': False,
                'require_user_input': False,
                'content': f'处理响应时出错: {str(e)}',
                'status': 'response_error'
            }
            try:
                current_state = await self.graph.aget_state(config)
                structured_resp = current_state.values.get('structured_response')
                
                # 1. 先正确获取 state 中的 messages（工具结果存在这里）
                messages = current_state.values.get('messages', [])  # 默认为空列表，避免 None
                
                # 正确打印 messages，用 get 避免 msg 为 None
                logger.info(f"当前 state 中的消息：{[msg.content for msg in messages if msg and hasattr(msg, 'content')]}")
                
                # 2. 检查是否有工具调用结果
                tool_messages = [msg for msg in messages if hasattr(msg, 'type') and msg.type == 'tool']
                if tool_messages:
                    # 如果有工具消息，检查最后一个工具调用的结果
                    last_tool_msg = tool_messages[-1]
                    logger.info(f"检测到工具消息：{last_tool_msg.content}")
                    
                    # 如果工具成功执行但模型没有生成最终响应，手动构造响应
                    if isinstance(structured_resp, ResponseFormat):
                        # 正常处理 ResponseFormat
                        match structured_resp.status:
                            case 'input_required':
                                return {
                                    'is_task_complete': False,
                                    'require_user_input': True,
                                    'content': structured_resp.message,
                                    'status': 'input_required'
                                }
                            case 'error':
                                return {
                                    'is_task_complete': False,
                                    'require_user_input': False,
                                    'content': f'错误: {structured_resp.message}',
                                    'status': 'error'
                                }
                            case 'completed':
                                return {
                                    'is_task_complete': True,
                                    'require_user_input': False,
                                    'content': structured_resp.message,
                                    'status': 'completed'
                                }
                            case _:
                                return {
                                    'is_task_complete': False,
                                    'require_user_input': True,
                                    'content': '未知响应状态，请重试',
                                    'status': 'unknown_status'
                                }
                    else:
                        # 工具成功但模型未生成响应，检查工具结果
                        try:
                            tool_result = last_tool_msg.content
                            if isinstance(tool_result, dict) and 'rates' in tool_result:
                                # 工具返回了有效汇率数据，但模型没有处理
                                rate = tool_result['rates'].get('INR', '未知')
                                base_currency = tool_result.get('base', 'USD')
                                date = tool_result.get('date', '最新')
                                
                                # 构造一个合理的响应
                                response_message = f"根据{date}汇率，1 {base_currency} = {rate} INR。请提供具体兑换金额。"
                                return {
                                    'is_task_complete': False,
                                    'require_user_input': True,
                                    'content': response_message,
                                    'status': 'input_required'
                                }
                            elif isinstance(tool_result, dict) and 'error' in tool_result:
                                # 工具执行出错
                                return {
                                    'is_task_complete': False,
                                    'require_user_input': False,
                                    'content': f'汇率查询失败: {tool_result["error"]}',
                                    'status': 'error'
                                }
                        except Exception as tool_e:
                            logger.error(f"处理工具结果时出错: {str(tool_e)}")
                
                # 3. 如果没有工具消息或处理失败，检查 structured_resp
                if not isinstance(structured_resp, ResponseFormat):
                    logger.warning(f"structured_resp 不是 ResponseFormat 类型: {type(structured_resp)} - {structured_resp}")
                    return {
                        'is_task_complete': False,
                        'require_user_input': True,
                        'content': '未能获取有效响应，请重试',
                        'status': 'invalid_response'
                    }

                # 4. 正常处理 ResponseFormat
                match structured_resp.status:
                    case 'input_required':
                        return {
                            'is_task_complete': False,
                            'require_user_input': True,
                            'content': structured_resp.message,
                            'status': 'input_required'
                        }
                    case 'error':
                        return {
                            'is_task_complete': False,
                            'require_user_input': False,
                            'content': f'错误: {structured_resp.message}',
                            'status': 'error'
                        }
                    case 'completed':
                        return {
                            'is_task_complete': True,
                            'require_user_input': False,
                            'content': structured_resp.message,
                            'status': 'completed'
                        }
                    case _:
                        return {
                            'is_task_complete': False,
                            'require_user_input': True,
                            'content': '未知响应状态，请重试',
                            'status': 'unknown_status'
                        }

            except Exception as e:
                logger.error(f"获取最终响应失败: {str(e)}", exc_info=True)
                return {
                    'is_task_complete': False,
                    'require_user_input': False,
                    'content': f'处理响应时出错: {str(e)}',
                    'status': 'response_error'
                }

    SUPPORTED_CONTENT_TYPES = ['text', 'text/plain']