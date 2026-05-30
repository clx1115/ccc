#!/usr/bin/env python3
"""
使用常规requests方法访问Pulte网站并解析nearbyplaces和amenities数据
"""

import os
import logging
import requests
import time
from urllib.parse import urlparse
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import urllib3
from bs4 import BeautifulSoup

# 禁用SSL警告
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

def ensure_directory_exists(directory):
    """确保目录存在，如果不存在则创建"""
    if not os.path.exists(directory):
        os.makedirs(directory)
        logger.info(f"创建目录: {directory}")

def get_filename_from_url(url):
    """从URL生成文件名"""
    parsed = urlparse(url)
    # 使用路径的最后部分作为文件名，如果为空则使用域名
    path_parts = parsed.path.strip('/').split('/')
    if path_parts and path_parts[-1]:
        filename = path_parts[-1]
    else:
        filename = parsed.netloc.replace('.', '_')
    
    # 确保文件名以.html结尾
    if not filename.endswith('.html'):
        filename += '.html'
    
    return filename

def parse_home_types(html_content):
    """解析HTML中的房屋类型"""
    try:
        soup = BeautifulSoup(html_content, 'html.parser')
        
        # 查找房屋类型容器
        home_types_container = soup.find('div', class_='CommunityOverview__home-plan-types')
        
        if not home_types_container:
            logger.warning("未找到CommunityOverview__home-plan-types")
            return []
        
        # 查找房屋类型列表
        home_types_list = home_types_container.find('ul', class_='CommunityOverview__home-plan-types-list')
        
        if not home_types_list:
            logger.warning("未找到CommunityOverview__home-plan-types-list")
            return []
        
        home_types = []
        for li in home_types_list.find_all('li'):
            home_type = li.get_text(strip=True)
            if home_type:
                home_types.append(home_type)
        
        logger.info(f"提取到 {len(home_types)} 个房屋类型: {home_types}")
        return home_types
        
    except Exception as e:
        logger.error(f"解析房屋类型时发生错误: {e}")
        return []

def parse_community_videos(html_content):
    """解析HTML中的社区视频"""
    try:
        soup = BeautifulSoup(html_content, 'html.parser')
        
        videos = []
        
        # 查找视频容器
        video_containers = soup.find_all('div', class_='CommunityOverview__video-container')
        
        for container in video_containers:
            # 查找YouTube视频
            youtube_divs = container.find_all('div', class_='youtube-video')
            
            for youtube_div in youtube_divs:
                # 方法1: 从data-idvideo属性获取视频ID
                lightbox_div = youtube_div.find('div', attrs={'data-idvideo': True})
                if lightbox_div:
                    video_id = lightbox_div.get('data-idvideo')
                    if video_id:
                        video_url = f"https://www.youtube.com/watch?v={video_id}"
                        videos.append(video_url)
                        logger.info(f"找到YouTube视频ID: {video_id}")
                        continue
                
                # 方法2: 从iframe src获取视频ID
                iframe = youtube_div.find('iframe')
                if iframe and iframe.get('src'):
                    src = iframe.get('src')
                    # 从YouTube embed URL中提取视频ID
                    if 'youtube' in src or 'youtu.be' in src:
                        if '/embed/' in src:
                            video_id = src.split('/embed/')[-1].split('?')[0]
                            video_url = f"https://www.youtube.com/watch?v={video_id}"
                            videos.append(video_url)
                            logger.info(f"从iframe提取YouTube视频ID: {video_id}")
                        elif 'youtu.be/' in src:
                            video_id = src.split('youtu.be/')[-1].split('?')[0]
                            video_url = f"https://www.youtube.com/watch?v={video_id}"
                            videos.append(video_url)
                            logger.info(f"从短链接提取YouTube视频ID: {video_id}")
        
        # 去重
        videos = list(set(videos))
        
        logger.info(f"提取到 {len(videos)} 个社区视频")
        return videos
        
    except Exception as e:
        logger.error(f"解析社区视频时发生错误: {e}")
        return []

def parse_neighborhood_features(html_content):
    """解析HTML中的nearbyplaces和amenities"""
    try:
        soup = BeautifulSoup(html_content, 'html.parser')
        
        # 查找neighborhood-features-container
        container = soup.find('div', class_='neighborhood-features-container')
        
        if not container:
            logger.warning("未找到neighborhood-features-container")
            return None, None
        
        # 查找所有neighborhood-item
        items = container.find_all('div', class_='neighborhood-item')
        
        nearbyplaces = []
        amenities = []
        
        for item in items:
            # 获取标题
            span = item.find('span')
            if not span:
                continue
                
            title = span.get_text(strip=True)
            logger.info(f"处理分组: {title}")
            
            # 获取列表项
            ul = item.find('ul', class_='neighborhood-feature-list')
            if not ul:
                continue
                
            items_list = []
            for li in ul.find_all('li'):
                text = li.get_text(strip=True)
                if text:
                    items_list.append({"name": text})
            
            # 根据标题分类
            if title.lower() == 'neighborhood features':
                nearbyplaces = items_list
                logger.info(f"提取到 {len(items_list)} 个nearbyplaces")
            elif title.lower() == 'amenities':
                amenities = items_list
                logger.info(f"提取到 {len(items_list)} 个amenities")
        
        return nearbyplaces, amenities
        
    except Exception as e:
        logger.error(f"解析HTML时发生错误: {e}")
        return None, None

def save_html_content(content, filename, output_dir='data/html'):
    """保存HTML内容到文件（可选）"""
    ensure_directory_exists(output_dir)
    filepath = os.path.join(output_dir, filename)
    
    try:
        with open(filepath, 'w', encoding='utf-8') as f:
            f.write(content)
        logger.info(f"HTML内容已保存到: {filepath}")
        return filepath
    except Exception as e:
        logger.error(f"保存HTML文件失败: {e}")
        return None

def is_third_party_url(url):
    """检查是否为第三方URL"""
    parsed = urlparse(url)
    domain = parsed.netloc.lower()
    
    # Pulte官方域名
    pulte_domains = ['www.pulte.com', 'pulte.com']
    
    return domain not in pulte_domains

def get_browser_headers():
    """获取标准浏览器请求头"""
    return {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7',
        'Accept-Language': 'en-US,en;q=0.9',
        'Accept-Encoding': 'gzip, deflate, br',
        'DNT': '1',
        'Connection': 'keep-alive',
        'Upgrade-Insecure-Requests': '1',
        'Sec-Fetch-Dest': 'document',
        'Sec-Fetch-Mode': 'navigate',
        'Sec-Fetch-Site': 'none',
        'Sec-Fetch-User': '?1',
        'Cache-Control': 'max-age=0',
    }

def get_page_and_parse(url, save_html=False, output_dir='data/html'):
    """获取页面并解析nearbyplaces和amenities数据"""
    
    # 检查是否为第三方URL
    if is_third_party_url(url):
        logger.warning(f"跳过第三方URL: {url}")
        return None
    
    session = requests.Session()
    
    retry_strategy = Retry(
        total=3,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
    )
    
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    
    headers = get_browser_headers()
    
    max_attempts = 3
    for attempt in range(max_attempts):
        try:
            logger.info(f"开始访问URL (尝试 {attempt + 1}/{max_attempts}): {url}")
            
            response = session.get(
                url, 
                headers=headers, 
                timeout=30,
                verify=False,
                allow_redirects=True
            )
            
            if response.status_code == 200:
                logger.info(f"成功获取页面，状态码: {response.status_code}")
                logger.info(f"页面内容长度: {len(response.text)} 字符")
                
                # 解析数据
                nearbyplaces, amenities = parse_neighborhood_features(response.text)
                home_types = parse_home_types(response.text)
                videos = parse_community_videos(response.text)
                
                # 可选：保存HTML文件
                if save_html:
                    filename = get_filename_from_url(url)
                    save_html_content(response.text, filename, output_dir)
                
                # 返回解析结果
                result = {
                    "url": url,
                    "nearbyplaces": nearbyplaces or [],
                    "amenities": amenities or [],
                    "home_types": home_types or [],
                    "videos": videos or []
                }
                
                logger.info(f"解析完成 - Nearby Places: {len(result['nearbyplaces'])}, Amenities: {len(result['amenities'])}, Home Types: {len(result['home_types'])}, Videos: {len(result['videos'])}")
                return result
                
            else:
                logger.warning(f"获取页面失败，状态码: {response.status_code}")
                if attempt < max_attempts - 1:
                    time.sleep(2 ** attempt)
                    continue
                    
        except Exception as e:
            logger.warning(f"异常 (尝试 {attempt + 1}): {e}")
            if attempt < max_attempts - 1:
                time.sleep(2 ** attempt)
                continue
    
    logger.error(f"获取页面失败: {url}")
    return None
    return None


def extract_cava_sub_communities(parent_html):
    """
    从 Cava 父页面解析 3 个子社区的详情
    """
    soup = BeautifulSoup(parent_html, 'html.parser')
    sub_communities = []
    
    neighborhoods_div = soup.find(id="neighborhoods-content")
    if neighborhoods_div:
        cards = neighborhoods_div.find_all('div', class_='home-card')
        for card in cards:
            name_el = card.find('h5') or card.find('span', class_='card-title')
            name = name_el.get_text(strip=True) if name_el else "Unknown Name"
            
            a_tag = card.find('a', href=True)
            href = a_tag['href'] if a_tag else ""
            link = f"https://www.denovahomes.com{href}" if href else ""
            
            price_el = card.find('span', class_='price')
            price_str = price_el.get_text(strip=True) if price_el else ""
            
            lat = card.get('data-latitude', '')
            lng = card.get('data-longitude', '')
            
            sub_communities.append({
                "name": name,
                "url": link,
                "price_from_str": price_str,
                "latitude": lat,
                "longitude": lng
            })
    return sub_communities


def parse_denova_community_details(soup, url):
    """
    解析子社区的基本详情并构建标准 JSON
    """
    import re
    # 提取社区名称
    h1 = soup.find('h1')
    name = h1.get_text(strip=True) if h1 else "Unknown Community"
    
    # 描述
    desc_article = soup.find('article', id='location-desc-article')
    if not desc_article:
        desc_article = soup.find('div', class_='desc-content')
    description = ""
    if desc_article:
        paragraphs = []
        for p in desc_article.find_all(['p', 'div']):
            p_text = p.get_text(strip=True)
            if p_text:
                paragraphs.append(p_text)
        description = "\n".join(paragraphs) if paragraphs else desc_article.get_text(strip=True)
        # 移除可能残留的 HTML 标签
        description = re.sub(r'<[^>]+>', '', description)
        
    # 地址与经纬度
    address = ""
    city = ""
    state = ""
    zip_code = ""
    lat = ""
    lng = ""
    
    dir_click = soup.find(class_='oi-directions-click')
    if dir_click:
        street = dir_click.get_text(strip=True)
        sibling = dir_click.next_sibling
        city_state_zip = ""
        while sibling:
            if isinstance(sibling, str) and sibling.strip():
                city_state_zip = sibling.strip()
                break
            elif sibling.name == 'br':
                pass
            sibling = sibling.next_sibling
        
        if not city_state_zip:
            parent_text = dir_click.parent.get_text('|', strip=True)
            parts = parent_text.split('|')
            for p in parts:
                if 'CA' in p:
                    city_state_zip = p.strip()
                    break
        
        if city_state_zip:
            address = f"{street}, {city_state_zip}"
            match = re.search(r'([^,]+),\s*([A-Z]{2})\s*(\d{5})', city_state_zip)
            if match:
                city = match.group(1).strip()
                state = match.group(2).strip()
                zip_code = match.group(3).strip()
        else:
            address = street
            
        href = dir_click.get('href', '')
        if 'q=' in href:
            coords = href.split('q=')[-1].split('&')[0]
            if ',' in coords:
                lat, lng = coords.split(',')[0].strip(), coords.split(',')[1].strip()
                
    if not lat or not lng:
        gmap = soup.find(id='gmap') or soup.find(class_='gmap')
        if gmap:
            lat = gmap.get('data-latitude', '')
            lng = gmap.get('data-longitude', '')
            
    phone = None
    for a in soup.find_all('a', href=True):
        if a['href'].startswith('tel:'):
            phone = a['href'].replace('tel:', '').strip()
            phone = phone.replace('(', '').replace(')', '').replace('-', '').replace(' ', '').strip()
            if len(phone) == 10:
                phone = f"({phone[:3]}) {phone[3:6]}-{phone[6:]}"
            break
            
    amenities = []
    
    images = []
    hero_box = soup.find(id='page-hero-box')
    if hero_box and hero_box.get('style'):
        style = hero_box.get('style')
        match = re.search(r'url\("?([^")]+)"?\)', style)
        if match:
            primary_img = match.group(1).split('?')[0].replace("'", "").replace('"', '').strip()
            images.append(primary_img)
            
    gallery_section = soup.find('section', class_=lambda c: c and 'photos-videos' in c)
    if gallery_section:
        for a in gallery_section.find_all('a', href=True):
            href = a['href']
            if 'media.denovahomes.com' in href:
                img_url = href.split('?')[0]
                if img_url not in images:
                    images.append(img_url)
                    
    if not images:
        images = []
        
    videos = []
    iframes = soup.find_all('iframe')
    for iframe in iframes:
        src = iframe.get('src', '')
        if 'youtube.com/embed/' in src:
            video_id = src.split('youtube.com/embed/')[-1].split('?')[0]
            video_url = f"https://www.youtube.com/watch?v={video_id}"
            if video_url not in videos:
                videos.append(video_url)
        elif 'youtu.be/' in src:
            video_id = src.split('youtu.be/')[-1].split('?')[0]
            video_url = f"https://www.youtube.com/watch?v={video_id}"
            if video_url not in videos:
                videos.append(video_url)
        
    return {
        "name": name,
        "description": description,
        "address": address,
        "phone": phone,
        "location": {
            "latitude": lat,
            "longitude": lng,
            "city": city or "",
            "state": state or "",
            "zip": zip_code or "",
            "county": ""
        },
        "images": images,
        "amenities": amenities,
        "videos": videos
    }


def parse_denova_floorplans(soup):
    """
    解析页面中所有的户型 plan-card
    """
    import re
    floorplans = []
    cards = soup.find_all('div', class_='plan-card')
    for card in cards:
        name_el = card.find('span', class_='plan-name')
        name = name_el.get_text(strip=True) if name_el else "Residence"
        
        a_tag = card.find('a', href=True)
        href = a_tag['href'] if a_tag else ""
        url = f"https://www.denovahomes.com{href}" if href else None
        
        price_str = card.get('data-price', '')
        if not price_str:
            price_el = card.find('span', class_='price')
            if price_el:
                price_str = price_el.get_text(strip=True)
        
        price = None
        if price_str:
            price_digits = re.sub(r'[^\d]', '', price_str)
            if price_digits:
                price = int(price_digits)
                
        sqft_el = card.find('span', class_='sq-ft')
        sqft = None
        if sqft_el:
            sqft_text = sqft_el.get_text(strip=True)
            sqft_digits = re.sub(r'[^\d]', '', sqft_text)
            if sqft_digits:
                sqft = int(sqft_digits)
            
        beds = None
        baths = None
        full_baths = None
        half_baths = None
        garage = None
        stories = None
        
        stats = card.find_all('span', class_='stat')
        for stat in stats:
            text = re.sub(r'\s+', ' ', stat.get_text(strip=True)).lower()
            if 'bed' in text:
                digits = re.findall(r'\d+', text)
                if digits:
                    beds = int(digits[0])
            elif 'bath' in text:
                full_match = re.search(r'(\d+)\s*full', text)
                half_match = re.search(r'(\d+)\s*half', text)
                if full_match:
                    full_baths = int(full_match.group(1))
                if half_match:
                    half_baths = int(half_match.group(1))
                if full_baths is None and half_baths is None:
                    digits = re.findall(r'\d+', text)
                    if digits:
                        full_baths = int(digits[0])
                        half_baths = 0
                fb = full_baths if full_baths is not None else 0
                hb = half_baths if half_baths is not None else 0
                baths = float(fb) + float(hb) * 0.5
            elif 'garage' in text or 'car' in text:
                digits = re.findall(r'\d+', text)
                if digits:
                    garage = int(digits[0])
            elif 'story' in text or 'stories' in text:
                stories = re.sub(r'[^\d]', '', text)
                
        img_tag = card.find('img', class_='box-img')
        img_url = img_tag.get('src', '').split('?')[0] if img_tag else None
        
        floorplans.append({
            "name": name,
            "url": url,
            "details": {
                "price": price,
                "beds": beds,
                "baths": baths,
                "full_baths": full_baths,
                "half_baths": half_baths,
                "car_garage": garage,
                "sqft": sqft,
                "stories": stories,
                "status": "",
                "image_url": img_url
            },
            "description": "",
            "floorplan_images": [img_url] if img_url else []
        })
    return floorplans


def parse_denova_specs(soup, community_name):
    """
    解析现房 spec-card
    """
    import re
    specs = []
    cards = soup.find_all('div', class_='spec-card')
    for card in cards:
        spec_id = card.get('data-listing-id', '')
        
        a_tag = card.find('a', href=True)
        href = a_tag['href'] if a_tag else ""
        url = f"https://www.denovahomes.com{href}" if href else None
        
        name_el = card.find('span', class_='plan-details-name')
        street = name_el.get_text(strip=True) if name_el else "Unknown Address"
        address = street
        
        price_el = card.find('span', class_='price', attrs={'bold': True})
        if not price_el:
            price_el = card.find('span', class_='price')
        price_str = price_el.get_text(strip=True) if price_el else ""
        price = 0
        if price_str:
            price_digits = re.sub(r'[^\d]', '', price_str)
            if price_digits:
                price = int(price_digits)
                
        sqft_el = card.find('span', class_='sq-ft')
        sqft_str = sqft_el.get_text(strip=True) if sqft_el else ""
        sqft = 0
        if sqft_str:
            sqft_digits = re.sub(r'[^\d]', '', sqft_str)
            if sqft_digits:
                sqft = int(sqft_digits)
                
        beds = 0
        baths = 0.0
        full_baths = 0
        half_baths = 0
        garage = 0.0
        stories = ""
        
        stats = card.find_all('span', class_='stat')
        for stat in stats:
            text = re.sub(r'\s+', ' ', stat.get_text(strip=True)).lower()
            if 'bed' in text:
                digits = re.findall(r'\d+', text)
                if digits:
                    beds = int(digits[0])
            elif 'bath' in text:
                full_match = re.search(r'(\d+)\s*full', text)
                half_match = re.search(r'(\d+)\s*half', text)
                if full_match:
                    full_baths = int(full_match.group(1))
                if half_match:
                    half_baths = int(half_match.group(1))
                if not full_baths and not half_baths:
                    digits = re.findall(r'\d+', text)
                    if digits:
                        full_baths = int(digits[0])
                baths = float(full_baths) + float(half_baths) * 0.5
            elif 'garage' in text or 'car' in text:
                digits = re.findall(r'\d+', text)
                if digits:
                    garage = float(digits[0])
            elif 'story' in text or 'stories' in text:
                digits = re.findall(r'\d+', text)
                if digits:
                    stories = digits[0]
                    
        span_el = card.find('div', class_='card-body').find('span', class_='d-block') if card.find('div', class_='card-body') else None
        plan_name = "Residence"
        if span_el:
            span_text = span_el.get_text(strip=True)
            plan_name = span_text.split('-')[0].strip()
            
        homesite_num = ""
        card_body = card.find('div', class_='card-body')
        if card_body:
            divs = card_body.find_all('div')
            for d in divs:
                d_text = d.get_text(strip=True)
                if 'homesite' in d_text.lower() or 'unit' in d_text.lower():
                    homesite_num = d_text.strip()
                    break
        
        spec_name = plan_name
        
        status = "Available"
        banner = card.find('div', class_='banner')
        if banner:
            status = banner.get_text(strip=True)
            
        img_tag = card.find('img', class_='box-img')
        img_url = img_tag.get('src', '').split('?')[0] if img_tag else None
        
        # 优先从具体的房源卡片上提取高精度经纬度
        lat = card.get('data-latitude', '')
        lng = card.get('data-longitude', '')
        if not lat or not lng:
            gmap = soup.find(id='gmap') or soup.find(class_='gmap')
            if gmap:
                lat = gmap.get('data-latitude', '')
                lng = gmap.get('data-longitude', '')
            
        specs.append({
            "name": spec_name,
            "plan": plan_name,
            "id": spec_id,
            "address": address,
            "price": price,
            "beds": beds,
            "baths": baths,
            "full_baths": full_baths,
            "half_baths": half_baths,
            "sqft": sqft,
            "car_garage": garage,
            "status": status,
            "readyDate": None,
            "image_url": img_url,
            "url": url,
            "latitude": lat,
            "longitude": lng,
            "images": [img_url] if img_url else [],
            "hoa": None,
            "property_tax": None,
            "city": "",
            "state": "",
            "county": "",
            "zip": "",
            "stories": stories,
            "home_insurance": None,
            "description": ""
        })
    return specs


def parse_denova_spec_detail(html_content):
    """
    解析现房详情页，获取更详细的字段，例如多图、详细描述、价格信息等
    """
    from bs4 import BeautifulSoup
    import re
    
    soup = BeautifulSoup(html_content, 'html.parser')
    
    # 1. 详细描述
    description = ""
    desc_div = soup.find('div', class_='location-desc')
    if desc_div:
        article = desc_div.find('article')
        if article:
            paragraphs = []
            for p in article.find_all(['p', 'span']):
                text = p.get_text(strip=True)
                if text:
                    paragraphs.append(text)
            description = "\n".join(paragraphs) if paragraphs else article.get_text(strip=True)
            # 移除可能残留的 HTML 标签
            description = re.sub(r'<[^>]+>', '', description)
            
    # 2. 轮播高清相册图片
    images = []
    # 从 photo-slider 轮播图容器中寻找
    photo_slider = soup.find(class_='photo-slider') or soup.find(id='photo-slider')
    if photo_slider:
        for a in photo_slider.find_all('a', href=True):
            href = a['href']
            if 'media.denovahomes.com' in href:
                clean_url = href.split('?')[0].strip()
                if clean_url not in images:
                    images.append(clean_url)
                    
    # 如果没找到，从整个页面里找所有 data-fancybox="photos" 的图片链接
    if not images:
        for a in soup.find_all('a', attrs={'data-fancybox': 'photos'}, href=True):
            href = a['href']
            if 'media.denovahomes.com' in href:
                clean_url = href.split('?')[0].strip()
                if clean_url not in images:
                    images.append(clean_url)
                    
    # 3. 价格与原始价格提取
    price = None
    original_price = None
    
    price_area = soup.find('section', class_='plan-details')
    if price_area:
        h2_price = price_area.find('h2', class_='text-highlight')
        if h2_price:
            price_digits = re.sub(r'[^\d]', '', h2_price.get_text())
            if price_digits:
                price = int(price_digits)
                
        del_price = price_area.find('del', class_='text-highlight')
        if del_price:
            del_digits = re.sub(r'[^\d]', '', del_price.get_text())
            if del_digits:
                original_price = int(del_digits)
                
    # 4. 建设状态 banner
    status = "Available"
    if price_area:
        h5_status = price_area.find('h5', class_='secondary-bg')
        if h5_status:
            status = h5_status.get_text(strip=True)
            
    return {
        "description": description,
        "images": images,
        "price": price,
        "original_price": original_price,
        "status": status
    }


def main():
    """主函数"""
    target_url = "https://www.pulte.com/homes/florida/tampa/zephyrhills/riverwood-211283"
    
    logger.info("开始获取并解析Pulte页面")
    
    result = get_page_and_parse(target_url, save_html=True)
    
    if result:
        logger.info("任务完成!")
        logger.info(f"URL: {result['url']}")
        logger.info(f"Nearby Places: {len(result['nearbyplaces'])}")
        logger.info(f"Amenities: {len(result['amenities'])}")
        logger.info(f"Home Types: {len(result['home_types'])}")
        logger.info(f"Videos: {len(result['videos'])}")
    else:
        logger.error("任务失败")

if __name__ == "__main__":
    main()