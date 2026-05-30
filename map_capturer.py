import time
import re
from urllib.parse import urlparse
import logging
try:
    from playwright.sync_api import sync_playwright, TimeoutError as PlaywrightTimeoutError
except ImportError:
    sync_playwright = None

logger = logging.getLogger(__name__)

def capture_community_map(url, s3_uploader, community_data):
    """
    使用 Playwright 捕获社区交互式地图截图，并上传至 S3。
    返回 S3 图片的 URL。
    """
    if not sync_playwright:
        logger.error("Playwright 未安装，无法截取地图！请运行 `pip install playwright` 和 `playwright install chromium`。")
        return None
        
    s3_url = None
    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            page = browser.new_page()
            
            logger.info(f"Playwright 正在访问社区页面以查找地图: {url}")
            # 设置较长的超时时间，地图加载可能较慢
            page.goto(url, timeout=60000, wait_until='load')
            # 额外等待一下以确保iframe注入完成
            time.sleep(3)
            
            # 查找 focus360 iframe 或其它常见的互动地图 iframe
            iframe_element = None
            try:
                iframe_element = page.wait_for_selector('iframe[src*="focus360.com"]', timeout=5000)
            except PlaywrightTimeoutError:
                try:
                    iframe_element = page.wait_for_selector('iframe[src*="alphavision"]', timeout=5000)
                except PlaywrightTimeoutError:
                    try:
                        iframe_element = page.wait_for_selector('iframe[src*="nspire"]', timeout=5000)
                    except PlaywrightTimeoutError:
                        pass
                        
            map_url = None
            if iframe_element:
                map_url = iframe_element.get_attribute('src')
                logger.info(f"找到交互式地图 iframe: {map_url}")
            
            # 如果没找到，尝试截取特定的包含互动地图的div (比如 id="sitemap")
            if not map_url:
                logger.warning("未找到典型的 interactive map iframe，尝试直接在当前页面截图特定的地图容器。")
                try:
                    # 尝试查找包含地图的通用类名
                    map_container = page.wait_for_selector('.interactive-site-map, #sitemap, .sitemap-container', timeout=5000)
                    if map_container:
                        logger.info("找到地图容器，准备截图...")
                        time.sleep(3) # 等待渲染
                        image_bytes = map_container.screenshot()
                        return _upload_bytes_to_s3(image_bytes, s3_uploader, community_data, "sitemap")
                except PlaywrightTimeoutError:
                    logger.error("无法在页面上找到任何交互式地图组件。")
                    browser.close()
                    return None
            
            # 如果找到了 iframe URL，直接去那个 iframe 页面截图，这样最干净
            if map_url:
                # 处理相对链接的情况
                if map_url.startswith('//'):
                    map_url = 'https:' + map_url
                elif map_url.startswith('/'):
                    parsed = urlparse(url)
                    map_url = f"{parsed.scheme}://{parsed.netloc}{map_url}"
                    
                logger.info(f"正在直接访问地图应用进行截屏: {map_url}")
                map_page = browser.new_page()
                map_page.goto(map_url, timeout=60000, wait_until='load')
                # 额外等待几秒钟确保地图上的动态元素(如可售状态标签)加载完毕
                time.sleep(8) 
                image_bytes = map_page.screenshot(full_page=True)
                s3_url = _upload_bytes_to_s3(image_bytes, s3_uploader, community_data, "sitemap")
                map_page.close()

            browser.close()
            
    except Exception as e:
        logger.error(f"Playwright 截图过程中出现错误: {e}")
        
    return s3_url

def _upload_bytes_to_s3(image_bytes, s3_uploader, community_data, prefix):
    import re
    community_name = community_data.get('name', 'unknown').replace(' ', '_')
    community_name = re.sub(r'[^A-Za-z0-9_]', '', community_name)
    
    # 生成唯一文件名
    import hashlib
    import time
    m = hashlib.md5()
    m.update(image_bytes)
    m.update(str(time.time()).encode('utf-8'))
    unique_name = m.hexdigest()[:16] + ".png"
    
    s3_object_path = f"community/{community_name}/{prefix}_{unique_name}"
    
    logger.info(f"正在上传截图到 S3: {s3_object_path}")
    return s3_uploader.upload_file(file_content=image_bytes, object_path=s3_object_path)
