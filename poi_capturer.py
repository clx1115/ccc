import time
import logging
try:
    from playwright.sync_api import sync_playwright
except ImportError:
    sync_playwright = None

logger = logging.getLogger(__name__)

def capture_nearby_places(url):
    """
    使用 Playwright 访问社区页面，点击地图上的各种分类（如 Schools, Restaurants），
    然后点击各个图钉提取信息框中的地名和地址。
    """
    results = {
        "schools": [],
        "dining": [],
        "shopping": [],
        "nearbyplaces": []
    }
    
    if not sync_playwright:
        logger.error("Playwright 未安装，无法抓取POI！")
        return results

    categories_mapping = {
        "Schools": "schools",
        "Restaurants": "dining",
        "Shopping": "shopping",
        "Grocery": "shopping",
        "Medical": "nearbyplaces",
        "Gas": "nearbyplaces"
    }

    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            page = browser.new_page()
            
            logger.info(f"POI Capturer: 正在访问页面: {url}")
            page.goto(url, timeout=60000, wait_until='load')
            
            # 等待 Google Map 加载
            try:
                page.wait_for_selector('#gmap, .gmap', timeout=10000)
            except Exception:
                logger.warning("未找到 Google Map，无法提取 POI。")
                browser.close()
                return results
                
            time.sleep(3) # 额外等待 Google API 加载和初始化
            
            for cat_name, output_list_name in categories_mapping.items():
                logger.info(f"POI Capturer: 开始处理分类 '{cat_name}'")
                
                try:
                    # 定位分类按钮
                    btn = page.locator(f"li:has-text('{cat_name}')").first
                        
                    if btn.is_visible():
                        btn.click()
                        time.sleep(3) # 等待图钉出现并完成动画
                        
                        # 获取所有的图钉，排除红点主图钉和底图控制按钮
                        pins = page.locator('.gm-style div[role="button"]:has(img:not([src*="red_dot.svg"]):not([src*="google_logo"]))').all()
                        logger.info(f"在 '{cat_name}' 下找到 {len(pins)} 个可能图钉。")
                        
                        max_pins = min(10, len(pins)) # 限制每个分类最多点击10个图钉，节省时间
                        for i in range(max_pins):
                            try:
                                current_pins = page.locator('.gm-style div[role="button"]:has(img:not([src*="red_dot.svg"]):not([src*="google_logo"]))').all()
                                if i >= len(current_pins):
                                    break
                                pin = current_pins[i]
                                
                                box = pin.bounding_box()
                                if not box or box['width'] < 5 or box['height'] < 5:
                                    continue
                                
                                # 点击图钉，使用 position 避免点到透明区域，并 force=True
                                pin.click(force=True, position={"x": box['width']/2, "y": box['height']/2})
                                time.sleep(1.5) # 等待信息框动画及API数据填充
                                
                                # 解析信息框
                                iw = page.locator('.gm-style-iw-c').first
                                if iw.is_visible():
                                    name = "Unknown Place"
                                    address = ""
                                    
                                    # 尝试获取标题栏中的名称
                                    title_el = iw.locator('.gm-style-iw-chr .gm-style-iw-ch span').first
                                    if title_el.is_visible():
                                        name = title_el.inner_text().strip()
                                    else:
                                        # 后备提取名称
                                        header = iw.locator('.gm-style-iw-chr').first
                                        if header.is_visible():
                                            name = header.inner_text().strip().split('\n')[0]
                                            
                                    # 获取地址
                                    body = iw.locator('.gm-style-iw-d').first
                                    if body.is_visible():
                                        address = body.inner_text().strip()
                                        
                                    if not address:
                                        continue
                                        
                                    if not name or name == "Unknown Place" or name == "":
                                        continue
                                        
                                    # 去重
                                    exists = any(item['address'] == address for item in results[output_list_name])
                                    if not exists and address:
                                        results[output_list_name].append({
                                            "name": name,
                                            "address": address
                                        })
                                        logger.info(f"提取 POI: {name} - {address}")
                                
                                # 关闭信息框以方便下一个点击
                                close_btn = page.locator('button.gm-ui-hover-effect').first
                                if close_btn.is_visible():
                                    close_btn.click()
                                    time.sleep(0.5)
                            except Exception as e:
                                logger.debug(f"点击图钉或解析时出错 (这很常见): {e}")
                                
                        # 再次点击按钮以取消选中，避免影响下一个分类
                        btn.click()
                        time.sleep(1)
                                
                except Exception as e:
                    logger.warning(f"分类 '{cat_name}' 提取失败或未找到该按钮: {e}")
                    
            browser.close()
            
    except Exception as e:
        logger.error(f"Playwright 运行异常: {e}")
        
    return results

if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO)
    res = capture_nearby_places('https://www.denovahomes.com/new-homes/ca/livermore/row-townhomes-at-cava/15635/')
    import json
    print(json.dumps(res, indent=2, ensure_ascii=False))
