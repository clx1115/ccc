import os
import logging
import requests
import time
import random
import socket
from requests_ip_rotator import ApiGateway
from dotenv import load_dotenv

# 猴子补丁 (Monkey Patch)：修复 requests_ip_rotator 库中 delete_gateway 的 Bug
# 当 AWS 凭证失效时，该库的 delete_gateway 会返回整数 0，导致 shutdown() 进行 += 运算时抛出 'int' object is not iterable 异常。
original_delete_gateway = ApiGateway.delete_gateway

def safe_delete_gateway(self, region, endpoints=None):
    res = original_delete_gateway(self, region, endpoints)
    if isinstance(res, int):
        return []
    return res

ApiGateway.delete_gateway = safe_delete_gateway

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('ip_rotator.log', encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# 加载环境变量
load_dotenv()

AWS_ACCESS_KEY_ID = os.getenv('AWS_ACCESS_KEY_ID')
AWS_SECRET_ACCESS_KEY = os.getenv('AWS_SECRET_ACCESS_KEY')
AWS_REGION = os.getenv('AWS_REGION', 'us-east-1')

class SimpleRotatorClient:
    _gateway_cache = {}  # domain -> (gateway, session, request_count, created_time)
    _max_requests_per_gateway = 50  # 每个Gateway最多使用50次请求后刷新
    _gateway_lifetime = 900  # Gateway生命周期15分钟（避免端点过期）
    _dns_error_threshold = 5  # 连续DNS错误阈值，超过后自动刷新Gateway

    def __init__(self, domain):
        self.domain = domain
        self.target_url = f"https://{self.domain}"
        self.gateway = None
        self.session = None
        self.user_agents = [
            'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
            'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:89.0) Gecko/20100101 Firefox/89.0',
            'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/14.1.1 Safari/605.1.15',
            'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36 Edg/91.0.864.59'
        ]

    def _check_dns(self, hostname):
        """检查DNS是否可以解析"""
        try:
            socket.gethostbyname(hostname)
            return True
        except socket.gaierror:
            return False
    
    def setup(self):
        # 允许强制直连模式
        if os.getenv('FORCE_DIRECT', '').lower() == 'true':
            logger.info("检测到 FORCE_DIRECT=true，强制使用普通 requests.Session 直连模式。")
            self.gateway = None
            self.session = requests.Session()
            SimpleRotatorClient._gateway_cache[self.domain] = (None, self.session, 0, time.time())
            return True
            
        # 检查基本网络连接
        logger.info("检查网络连接...")
        if not self._check_dns("www.google.com"):
            logger.error("DNS解析失败，请检查网络连接")
            # 尝试使用备用DNS
            logger.info("尝试使用备用DNS服务器...")
        
        # 检查是否需要刷新Gateway
        need_refresh = False
        if self.domain in SimpleRotatorClient._gateway_cache:
            gateway, session, request_count, created_time = SimpleRotatorClient._gateway_cache[self.domain]
            
            # 检查是否超过请求次数限制
            if request_count >= self._max_requests_per_gateway:
                logger.info(f"Gateway已达到请求次数限制({request_count}次)，需要刷新")
                need_refresh = True
            
            # 检查是否超过生命周期
            elif time.time() - created_time > self._gateway_lifetime:
                logger.info(f"Gateway已超过生命周期({(time.time() - created_time)/60:.1f}分钟)，需要刷新")
                need_refresh = True
            
            if need_refresh:
                # 关闭旧的Gateway
                try:
                    gateway.shutdown()
                    logger.info(f"已关闭旧的API Gateway: {self.domain}")
                except Exception as e:
                    logger.warning(f"关闭旧Gateway时出错: {e}")
                del SimpleRotatorClient._gateway_cache[self.domain]
            else:
                # 复用现有Gateway
                self.gateway, self.session = gateway, session
                logger.info(f"已复用API Gateway: {self.domain} (已使用{request_count}次)")
                return True
        
        # 创建新的Gateway，带重试机制
        max_setup_retries = 3
        for retry in range(max_setup_retries):
            try:
                logger.info(f"初始化新的API Gateway: {self.domain} (尝试 {retry+1}/{max_setup_retries})")
                # 使用更多稳定区域，优先美国和欧洲
                self.gateway = ApiGateway(
                    self.target_url,
                    regions=[
                        'us-east-1', 'us-east-2', 'us-west-1', 'us-west-2',  # 美国4个
                        'eu-west-1', 'eu-central-1',  # 欧洲2个
                        'ap-southeast-1', 'ap-northeast-1'  # 亚洲2个
                    ]
                )
                self.gateway.start(force=True)
                logger.info(f"API Gateway启动成功，endpoints数量: {len(self.gateway.endpoints)}")
                
                # 验证endpoints是否可用
                if self.gateway.endpoints:
                    logger.info(f"可用endpoints: {self.gateway.endpoints}")
                
                self.session = requests.Session()
                self.session.mount("https://", self.gateway)
                time.sleep(2)
                # 缓存本域名的gateway和session，记录请求次数和创建时间
                SimpleRotatorClient._gateway_cache[self.domain] = (self.gateway, self.session, 0, time.time())
                return True
            except Exception as e:
                logger.error(f"API Gateway初始化失败 (尝试 {retry+1}/{max_setup_retries}): {e}")
                if 'UnrecognizedClientException' in str(e) or 'SignatureDoesNotMatch' in str(e) or 'InvalidSignatureException' in str(e):
                    logger.error("AWS凭证无效/过期，直接终止重试，快速降级直连。")
                    logger.warning("降级为普通 requests.Session 直连模式。")
                    self.gateway = None
                    self.session = requests.Session()
                    SimpleRotatorClient._gateway_cache[self.domain] = (None, self.session, 0, time.time())
                    return True
                if retry < max_setup_retries - 1:
                    wait_time = (retry + 1) * 5
                    logger.info(f"等待 {wait_time} 秒后重试...")
                    time.sleep(wait_time)
                else:
                    logger.error("API Gateway初始化完全失败，建议检查：")
                    logger.error("1. AWS凭证是否正确")
                    logger.error("2. 网络DNS是否正常")
                    logger.error("3. 是否可以访问AWS服务")
                    logger.warning("降级为普通 requests.Session 直连模式。")
                    self.gateway = None
                    self.session = requests.Session()
                    SimpleRotatorClient._gateway_cache[self.domain] = (None, self.session, 0, time.time())
                    return True
        return False

    def get_random_headers(self, referer=None):
        headers = {
            'User-Agent': random.choice(self.user_agents),
            'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7',
            'Accept-Language': 'en-US,en;q=0.9',
            'Accept-Encoding': 'gzip, deflate, br',
            'Connection': 'keep-alive',
            'Upgrade-Insecure-Requests': '1',
            'Cache-Control': 'max-age=0',
            'Sec-Fetch-Dest': 'document',
            'Sec-Fetch-Mode': 'navigate',
            'Sec-Fetch-Site': 'none',
            'Sec-Fetch-User': '?1',
            'sec-ch-ua': '"Not_A Brand";v="8", "Chromium";v="120", "Google Chrome";v="120"',
            'sec-ch-ua-mobile': '?0',
            'sec-ch-ua-platform': '"Windows"'
        }
        if referer:
            headers['Referer'] = referer
        return headers

    def get_current_ip(self):
        if self.gateway and self.gateway.endpoints:
            return random.choice(self.gateway.endpoints)
        return "Unknown"
    
    def _increment_request_count(self):
        """增加当前Gateway的请求计数"""
        if self.domain in SimpleRotatorClient._gateway_cache:
            gateway, session, request_count, created_time = SimpleRotatorClient._gateway_cache[self.domain]
            SimpleRotatorClient._gateway_cache[self.domain] = (gateway, session, request_count + 1, created_time)
    
    def _refresh_gateway(self):
        """
        刷新Gateway连接（关闭旧的，创建新的）
        
        Returns:
            bool: 刷新是否成功
        """
        try:
            logger.info(f"开始刷新Gateway: {self.domain}")
            
            # 关闭旧的Gateway
            if self.gateway:
                try:
                    self.gateway.shutdown()
                    logger.info("旧Gateway已关闭")
                except Exception as e:
                    logger.warning(f"关闭旧Gateway时出错: {e}")
            
            # 从缓存中移除
            if self.domain in SimpleRotatorClient._gateway_cache:
                del SimpleRotatorClient._gateway_cache[self.domain]
            
            # 重新初始化
            logger.info("重新初始化Gateway...")
            success = self.setup()
            
            if success:
                logger.info("Gateway刷新成功")
                return True
            else:
                logger.error("Gateway刷新失败")
                return False
                
        except Exception as e:
            logger.error(f"刷新Gateway时出错: {e}")
            return False

    def get(self, url, max_retries=10, referer=None, fallback_after=3, **kwargs):
        """
        发送GET请求，支持自动降级和Gateway刷新
        
        Args:
            url: 请求URL
            max_retries: 最大重试次数
            referer: Referer头
            fallback_after: DNS错误多少次后降级到直接请求
            **kwargs: 其他请求参数
        """
        dns_error_count = 0
        gateway_refreshed = False  # 标记是否已经刷新过Gateway
        
        for attempt in range(max_retries):
            try:
                # 每次重试都使用新的headers
                headers = self.get_random_headers(referer=referer)
                if 'headers' in kwargs:
                    headers.update(kwargs['headers'])
                kwargs['headers'] = headers
                
                logger.info(f"发送 GET 请求到 {url} (尝试 {attempt+1}/{max_retries})")
                logger.info(f"当前endpoint: {self.get_current_ip()}")
                response = self.session.get(url, timeout=20, **kwargs)
                if response.status_code == 200:
                    logger.info(f"请求成功: {url}")
                    # 增加请求计数
                    self._increment_request_count()
                    return response
                elif response.status_code == 403:
                    logger.warning(f"访问被拒绝 {url}, 重试 {attempt+1}/{max_retries}")
                    # 403错误时固定延迟3秒
                    logger.info(f"等待 3 秒后重试...")
                    time.sleep(3)
                    continue
                else:
                    logger.error(f"请求失败 {url}: HTTP {response.status_code}")
                    return response
            except Exception as e:
                error_msg = str(e)
                logger.error(f"请求失败 {url}: {error_msg}")
                
                # 检测DNS解析错误
                is_dns_error = "Failed to resolve" in error_msg or "Name or service not known" in error_msg
                if is_dns_error:
                    dns_error_count += 1
                    logger.warning(f"DNS解析失败 ({dns_error_count}次)")
                    
                    # 达到降级阈值且还没刷新过
                    if dns_error_count >= fallback_after and not gateway_refreshed:
                        logger.warning(f"DNS错误已达{fallback_after}次，尝试刷新Gateway...")
                        
                        # 先尝试刷新Gateway（只刷新一次）
                        if self._refresh_gateway():
                            logger.info("Gateway刷新成功，重置DNS错误计数")
                            gateway_refreshed = True
                            dns_error_count = 0  # 重置计数
                            time.sleep(2)
                            continue
                        else:
                            logger.error("Gateway刷新失败")
                            gateway_refreshed = True  # 标记已尝试，避免重复刷新
                    
                    # 如果已经刷新过但还是失败，或者刷新失败，直接降级
                    if gateway_refreshed and dns_error_count >= 2:
                        logger.warning("Gateway刷新后仍然失败，降级到直接请求（不使用代理）...")
                        try:
                            direct_response = requests.get(url, timeout=20, **kwargs)
                            if direct_response.status_code == 200:
                                logger.info(f"直接GET请求成功: {url}")
                                return direct_response
                            else:
                                logger.warning(f"直接请求返回状态码: {direct_response.status_code}")
                                return direct_response
                        except Exception as direct_error:
                            logger.error(f"直接GET请求也失败: {direct_error}")
                            return None
                
                # 异常错误时延迟
                wait_time = 2 if is_dns_error else 3
                logger.info(f"等待 {wait_time} 秒后重试...")
                time.sleep(wait_time)
        
        logger.error(f"达到最大重试次数，请求失败: {url}")
        return None

    def post(self, url, max_retries=5, fallback_after=3, **kwargs):
        """
        发送POST请求，支持自动降级
        
        Args:
            url: 请求URL
            max_retries: 最大重试次数
            fallback_after: DNS错误多少次后降级到直接请求
            **kwargs: 其他请求参数
        """
        headers = self.get_random_headers()
        if 'headers' in kwargs:
            headers.update(kwargs['headers'])
        kwargs['headers'] = headers
        
        dns_error_count = 0
        gateway_refreshed = False  # 标记是否已经刷新过Gateway
        
        # 先尝试使用代理
        for attempt in range(max_retries):
            try:
                logger.info(f"发送 POST 请求到 {url} (尝试 {attempt+1}/{max_retries})")
                logger.info(f"当前endpoint: {self.get_current_ip()}")
                response = self.session.post(url, timeout=15, **kwargs)
                if response.status_code == 200:
                    logger.info(f"POST请求成功: {url}")
                    self._increment_request_count()
                    return response
                elif response.status_code == 403:
                    logger.warning(f"POST访问被拒绝 {url}, 重试 {attempt+1}/{max_retries}")
                    time.sleep(1.5 * (attempt + 1))
                    continue
                else:
                    logger.error(f"POST请求失败 {url}: HTTP {response.status_code}")
                    return response
            except Exception as e:
                error_msg = str(e)
                logger.error(f"POST请求失败 {url}: {error_msg}")
                
                # 检测DNS解析错误
                is_dns_error = "Failed to resolve" in error_msg or "Name or service not known" in error_msg
                if is_dns_error:
                    dns_error_count += 1
                    logger.warning(f"DNS解析失败 ({dns_error_count}次)")
                    
                    # 达到降级阈值且还没刷新过
                    if dns_error_count >= fallback_after and not gateway_refreshed:
                        logger.warning(f"DNS错误已达{fallback_after}次，尝试刷新Gateway...")
                        
                        # 先尝试刷新Gateway（只刷新一次）
                        if self._refresh_gateway():
                            logger.info("Gateway刷新成功，重置DNS错误计数")
                            gateway_refreshed = True
                            dns_error_count = 0  # 重置计数
                            time.sleep(2)
                            continue
                        else:
                            logger.error("Gateway刷新失败")
                            gateway_refreshed = True  # 标记已尝试，避免重复刷新
                    
                    # 如果已经刷新过但还是失败，或者刷新失败，直接降级
                    if gateway_refreshed and dns_error_count >= 2:
                        logger.warning("Gateway刷新后仍然失败，降级到直接请求（不使用代理）...")
                        try:
                            direct_response = requests.post(url, timeout=15, **kwargs)
                            if direct_response.status_code == 200:
                                logger.info(f"直接POST请求成功: {url}")
                                return direct_response
                            else:
                                logger.warning(f"直接请求返回状态码: {direct_response.status_code}")
                                return direct_response
                        except Exception as direct_error:
                            logger.error(f"直接POST请求也失败: {direct_error}")
                            return None
                
                time.sleep(1.5 * (attempt + 1))
        
        logger.error(f"达到最大重试次数，POST请求失败: {url}")
        return None

    def close(self):
        """关闭API Gateway，带重试和错误处理"""
        if self.gateway:
            try:
                # 获取使用统计
                request_count = 0
                if self.domain in SimpleRotatorClient._gateway_cache:
                    _, _, request_count, _ = SimpleRotatorClient._gateway_cache[self.domain]
                
                logger.info(f"正在关闭API Gateway: {self.domain} (已使用{request_count}次)")
                
                # 尝试优雅关闭
                self.gateway.shutdown()
                logger.info(f"API Gateway已关闭: {self.domain}")
                
                # 从缓存中移除
                if self.domain in SimpleRotatorClient._gateway_cache:
                    del SimpleRotatorClient._gateway_cache[self.domain]
                    
            except Exception as e:
                logger.warning(f"关闭API Gateway时出现错误: {e}")
                logger.info("某些API端点可能无法正确删除，这通常不会影响功能")
                
                # 即使关闭失败，也要从缓存中移除，避免重复使用失效的连接
                if self.domain in SimpleRotatorClient._gateway_cache:
                    del SimpleRotatorClient._gateway_cache[self.domain]
    
    @classmethod
    def cleanup_all_gateways(cls, force_shutdown=True):
        """
        清理所有缓存的Gateway连接
        
        Args:
            force_shutdown (bool): 是否强制关闭Gateway
                - True: 完全清理，关闭Gateway并清空缓存（默认）
                - False: 轻量清理，只清理失败端点，保留Gateway缓存
        """
        if force_shutdown:
            logger.info("开始完全清理所有API Gateway连接...")
            
            for domain, (gateway, session, request_count, created_time) in list(cls._gateway_cache.items()):
                try:
                    logger.info(f"清理域名 {domain} 的API Gateway (已使用{request_count}次)")
                    gateway.shutdown()
                    logger.info(f"成功清理域名 {domain}")
                except Exception as e:
                    logger.warning(f"清理域名 {domain} 时出错: {e}")
            
            # 清空缓存
            cls._gateway_cache.clear()
            logger.info("所有API Gateway完全清理完成")
        else:
            logger.info("执行轻量清理（保留Gateway缓存）...")
            # 轻量清理：只清理失败的端点，不关闭Gateway
            for domain, (gateway, session, request_count, created_time) in cls._gateway_cache.items():
                try:
                    # 可以在这里添加清理失败端点的逻辑
                    # 例如：gateway.clear_failed_endpoints()
                    logger.info(f"轻量清理域名 {domain}（保留Gateway，已使用{request_count}次）")
                except Exception as e:
                    logger.warning(f"轻量清理域名 {domain} 时出错: {e}")
            
            logger.info("轻量清理完成，Gateway缓存已保留")

if __name__ == "__main__":
    domain = "www.kbhome.com"
    client = SimpleRotatorClient(domain)
    try:
        if client.setup():
            print(f"当前IP: {client.get_current_ip()}")
            print("\n测试访问目标网站:")
            url = f"https://{domain}"
            response = client.get(url)
            if response:
                print(f"访问成功，状态码: {response.status_code}")
                print(f"页面内容长度: {len(response.text)}")
            else:
                print("访问失败")
    except Exception as e:
        print(f"测试失败: {e}")
    finally:
        client.close()