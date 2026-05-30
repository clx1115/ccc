import json
import os
import time
import logging
import sys
import signal
import atexit
import re
from datetime import datetime
import mysql.connector.pooling
# 引入并全局 Monkey Patch MySQLConnectionPool.get_connection，防止 transient packet loss 报错
try:
    _original_get_connection = mysql.connector.pooling.MySQLConnectionPool.get_connection
    def robust_get_connection(self):
        import time
        max_retries = 5
        for attempt in range(max_retries):
            try:
                return _original_get_connection(self)
            except Exception as e:
                print(f"[连接池获取连接重试 {attempt + 1}/{max_retries}] 失败原因: {e}", flush=True)
                if attempt < max_retries - 1:
                    time.sleep(2 ** attempt)
                else:
                    raise e
    mysql.connector.pooling.MySQLConnectionPool.get_connection = robust_get_connection
except Exception as e:
    pass

from ip_rotator_client import SimpleRotatorClient
from get_page import (
    extract_cava_sub_communities,
    parse_denova_community_details,
    parse_denova_floorplans,
    parse_denova_specs,
    parse_denova_spec_detail
)
from image_downloader import MySQLImageCache, S3Uploader
from map_capturer import capture_community_map
from poi_capturer import capture_nearby_places
from bs4 import BeautifulSoup

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('crawler.log', encoding='utf-8'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

# 全局变量用于资源管理
client = None
downloader_instances = []
global_downloader = None  # 全局共享的 ImageDownloader 实例

def cleanup_resources():
    """清理所有资源"""
    global client, downloader_instances
    logger.info("开始执行资源清理...")
    
    # 清理图片下载器实例
    for downloader in downloader_instances:
        try:
            if hasattr(downloader, 'close'):
                downloader.close()
                logger.info("✓ 图片下载器资源已清理")
        except Exception as e:
            logger.error(f"清理图片下载器时出错: {e}")
    downloader_instances.clear()
    
    # 清理IP轮询客户端
    if client:
        try:
            client.close()
            logger.info("✓ IP轮询客户端已关闭")
        except Exception as e:
            logger.error(f"关闭IP轮询客户端时出错: {e}")
            
    # 清理数据库连接
    try:
        temp_cache = MySQLImageCache()
        temp_cache.close()
        logger.info("✓ 数据库连接已清理")
    except Exception as e:
        logger.error(f"清理数据库连接时出错: {e}")
    
    logger.info("资源清理完成")

def signal_handler(signum, frame):
    """信号处理器"""
    logger.info(f"收到信号 {signum}，开始清理资源...")
    cleanup_resources()
    logger.info("程序退出")
    sys.exit(0)

def main():
    """主函数"""
    global client, global_downloader
    
    # 注册信号处理器
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    atexit.register(cleanup_resources)
    
    client = SimpleRotatorClient("www.denovahomes.com")
    
    try:
        if not client.setup():
            logger.error("IP轮询客户端初始化失败!")
            return
            
        cava_url = "https://www.denovahomes.com/new-homes/ca/livermore/cava/13309/"
        logger.info(f"开始抓取 Cava 父级页面: {cava_url}")
        
        response = client.get(cava_url)
        if not response or response.status_code != 200:
            logger.error(f"无法获取 Cava 页面，状态码: {response.status_code if response else 'None'}")
            return
            
        sub_communities = extract_cava_sub_communities(response.text)
        logger.info(f"成功解析出 {len(sub_communities)} 个子社区")
        
        # 当 requests 拿到的 HTML 不包含动态渲染的子社区内容时，降级使用 Playwright 渲染
        if not sub_communities:
            logger.warning(f"requests 未能解析到子社区（HTML长度={len(response.text)}, 包含neighborhoods-content={'neighborhoods-content' in response.text}），尝试使用 Playwright 渲染...")
            try:
                from playwright.sync_api import sync_playwright
                with sync_playwright() as p:
                    browser = p.chromium.launch(headless=True)
                    page = browser.new_page()
                    
                    try:
                        # 使用 domcontentloaded 避免因为第三方广告、跟踪像素或 WebSockets 导致 networkidle 挂起超时
                        logger.info("正在使用 Playwright 加载页面 (domcontentloaded)...")
                        page.goto(cava_url, timeout=30000, wait_until='domcontentloaded')
                        
                        # 显式等待子社区的核心内容容器加载出来
                        logger.info("等待子社区内容容器渲染 (#neighborhoods-content)...")
                        page.wait_for_selector('#neighborhoods-content', timeout=15000)
                    except Exception as goto_err:
                        logger.warning(f"Playwright 导航/等待选择器时发生非致命异常（将尝试提取已渲染的 HTML）: {goto_err}")
                        
                    time.sleep(3)  # 额外给 3 秒以确保 JS 完全解析渲染
                    rendered_html = page.content()
                    browser.close()
                    
                logger.info(f"Playwright 渲染完成，HTML 长度: {len(rendered_html)} 字符")
                sub_communities = extract_cava_sub_communities(rendered_html)
                logger.info(f"Playwright 渲染后解析出 {len(sub_communities)} 个子社区")
            except Exception as e:
                logger.error(f"Playwright 渲染失败: {e}")
        
        output_dir = 'data'
        json_dir = os.path.join(output_dir, 'json')
        os.makedirs(json_dir, exist_ok=True)
        
        saved_files = []
        total_communities = 0
        
        # 遍历子社区进行详细爬取
        for idx, sub in enumerate(sub_communities):
            sub_name = sub["name"]
            sub_url = sub["url"]
            logger.info(f"[{idx+1}/{len(sub_communities)}] 正在抓取子社区: {sub_name} -> {sub_url}")
            
            # 请求子社区页面
            sub_res = client.get(sub_url)
            if not sub_res or sub_res.status_code != 200:
                logger.warning(f"获取子社区页面失败: {sub_name}，跳过该子社区")
                continue
                
            soup = BeautifulSoup(sub_res.text, 'html.parser')
            
            # 解析基本详情
            details = parse_denova_community_details(soup, sub_url)
            # 解析户型
            floorplans = parse_denova_floorplans(soup)
            # 解析现房
            specs = parse_denova_specs(soup, sub_name)
            
            # 深度爬取现房的详细页以获取高精度相册大图与详细描述
            for spec in specs:
                spec_url = spec.get("url")
                if spec_url and spec_url.startswith("http"):
                    logger.info(f"正在爬取现房详情页: {spec['name']} -> {spec_url}")
                    spec_res = client.get(spec_url)
                    if spec_res and spec_res.status_code == 200:
                        spec_detail = parse_denova_spec_detail(spec_res.text)
                        
                        # 覆盖或补充基本数据
                        if spec_detail.get("description"):
                            spec["description"] = spec_detail["description"]
                        if spec_detail.get("images"):
                            spec["images"] = spec_detail["images"]
                            spec["image_url"] = spec_detail["images"][0]
                        if spec_detail.get("price"):
                            spec["price"] = spec_detail["price"]
                        if spec_detail.get("status"):
                            spec["status"] = spec_detail["status"]
                        
                        logger.info(f"成功丰富现房数据: 提取到 {len(spec.get('images', []))} 张相册图片")
                    else:
                        logger.warning(f"无法获取现房详情页: {spec['name']}，保留基础卡片数据")

            # 深度爬取户型的详细页以获取高精度相册大图与详细描述 (户型介绍)
            for plan in floorplans:
                plan_url = plan.get("url")
                if plan_url and plan_url.startswith("http"):
                    logger.info(f"正在爬取户型详情页: {plan['name']} -> {plan_url}")
                    plan_res = client.get(plan_url)
                    if plan_res and plan_res.status_code == 200:
                        plan_detail = parse_denova_spec_detail(plan_res.text)
                        
                        # 覆盖或补充户型数据
                        if plan_detail.get("description"):
                            plan["description"] = plan_detail["description"]
                            
                        logger.info(f"成功丰富户型数据: 提取到户型描述")
                    else:
                        logger.warning(f"无法获取户型详情页: {plan['name']}，保留基础卡片数据")

            
            # 计算数据范围
            prices = []
            sqfts = []
            beds_list = []
            baths_list = []
            stories_list = []
            garages = []
            for p in floorplans:
                det = p["details"]
                if det.get("price"):
                    prices.append(det["price"])
                if det.get("sqft"):
                    sqfts.append(det["sqft"])
                if det.get("beds"):
                    beds_list.append(det["beds"])
                if det.get("baths") is not None:
                    baths_list.append(det["baths"])
                if det.get("stories") and str(det["stories"]).isdigit():
                    stories_list.append(int(det["stories"]))
                if det.get("car_garage"):
                    garages.append(det["car_garage"])

            price_range = f"${min(prices):,} - ${max(prices):,}" if prices else None
            sqft_range = f"{min(sqfts)} - {max(sqfts)}" if sqfts else None
            bed_range = f"{min(beds_list)} - {max(beds_list)}" if beds_list else None
            bath_range = f"{min(baths_list)} - {max(baths_list)}" if baths_list else None
            stories_range = f"{min(stories_list)} - {max(stories_list)}" if stories_list else None
            car_garage = f"{min(garages)} - {max(garages)}" if garages else None
            
            # 从URL提取社区ID
            comm_id_match = re.search(r'/(\d+)/?$', sub_url)
            community_id = comm_id_match.group(1) if comm_id_match else str(int(time.time()))
            
            # 获取交互式地图截图
            logger.info(f"正在尝试捕获社区 {sub_name} 的交互式地图截图...")
            s3_uploader = S3Uploader()
            map_s3_url = capture_community_map(sub_url, s3_uploader, details)
            plan_list = [map_s3_url] if map_s3_url else []
            
            # 捕获社区周边的 POI 信息
            logger.info(f"正在尝试捕获社区 {sub_name} 的周边设施 POI (这可能需要一些时间)...")
            poi_data = capture_nearby_places(sub_url)
            
            # 构建符合 standard_schema 的 JSON 数据
            standard_data = {
                "timestamp": datetime.now().isoformat(),
                "name": details["name"],
                "status": "Active",
                "url": sub_url,
                "price_from": sub["price_from_str"],
                "address": details["address"],
                "phone": details["phone"],
                "description": details["description"],
                "images": details["images"],
                "location": {
                    "latitude": details["location"]["latitude"] or sub["latitude"],
                    "longitude": details["location"]["longitude"] or sub["longitude"],
                    "city": details["location"]["city"],
                    "state": details["location"]["state"],
                    "county": details["location"]["county"],
                    "zip": details["location"]["zip"]
                },
                "details": {
                    "price_range": price_range,
                    "sqft_range": sqft_range,
                    "bed_range": bed_range,
                    "bath_range": bath_range,
                    "stories_range": stories_range,
                    "community_count": len(floorplans),
                    "car_garage": car_garage,
                    "home_type": ""
                },
                "amenities": details["amenities"],
                "homeplans": floorplans,
                "homesites": specs,
                "nearbyplaces": poi_data.get("nearbyplaces", []),
                "collections": [],
                "planList": plan_list,
                "schools": poi_data.get("schools", []),
                "dining": poi_data.get("dining", []),
                "shopping": poi_data.get("shopping", []),
                "videos": details.get("videos", [])
            }
            
            # 保存到标准 JSON 文件中
            clean_name = details["name"].replace(' ', '-').replace('/', '-')
            filename = f"denovahome-{clean_name}_{community_id}.json"
            filepath = os.path.join(json_dir, filename)
            
            with open(filepath, 'w', encoding='utf-8') as f:
                json.dump(standard_data, f, indent=2, ensure_ascii=False)
                
            logger.info(f"已保存子社区 JSON 数据: {filepath}")
            saved_files.append(filepath)
            total_communities += 1
            
            # 调用图片下载器和入库程序
            try:
                logger.info(f"开始图片处理和数据库同步: {sub_name}")
                if global_downloader is None:
                    from image_downloader import ImageDownloader
                    global_downloader = ImageDownloader()
                    downloader_instances.append(global_downloader)
                    logger.info("✓ 已创建全局 ImageDownloader 实例")
                
                global_downloader.process_json_file(filepath)
                logger.info(f"成功完成该子社区的全部处理与同步!")
            except Exception as e:
                logger.error(f"图片处理和入库失败 {sub_name}: {e}")
                
            # 延时避开反爬频控
            time.sleep(2)
            
        logger.info(f"全部 Cava 子社区抓取任务完成! 总共处理了 {total_communities} 个社区")
        
        # 保存运行概要文件
        summary = {
            "timestamp": datetime.now().isoformat(),
            "total_communities": total_communities,
            "saved_files": saved_files,
            "cava_url": cava_url
        }
        summary_file = os.path.join(output_dir, 'processing_summary.json')
        with open(summary_file, 'w', encoding='utf-8') as f:
            json.dump(summary, f, indent=2, ensure_ascii=False)
        logger.info(f"已成功将处理报告保存至: {summary_file}")
        
    except KeyboardInterrupt:
        logger.info("程序被用户手动中断")
    except Exception as e:
        logger.error(f"主程序执行出错: {e}")
    finally:
        cleanup_resources()

if __name__ == "__main__":
    main()