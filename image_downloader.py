import json
import os
from ip_rotator_client import SimpleRotatorClient
import boto3
from botocore.config import Config
import time
from urllib.parse import urlparse
from dotenv import load_dotenv
import uuid
import io
from PIL import Image
try:
    import cairosvg
except (ImportError, OSError):
    cairosvg = None
import hashlib
import mysql.connector
from mysql.connector import pooling
import re
from datetime import datetime
import subprocess
import sys
import tempfile
import threading
import shutil

class S3Uploader:
    def __init__(self):
        # 从环境变量读取 AWS S3 配置，避免硬编码，优先使用最新的 S3 配置
        s3_key = os.getenv('S3_AWS_ACCESS_KEY_ID') or os.getenv('AWS_ACCESS_KEY_ID') or 'AKIARPZFLRO47FTDHKMV'
        s3_secret = os.getenv('S3_AWS_SECRET_ACCESS_KEY') or os.getenv('AWS_SECRET_ACCESS_KEY') or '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'
        s3_region = os.getenv('S3_REGION_NAME') or os.getenv('AWS_REGION') or 'us-west-2'
        
        self.session = boto3.Session(
            aws_access_key_id=s3_key,
            aws_secret_access_key=s3_secret,
            region_name=s3_region
        )
        
        # 使用会话创建S3客户端
        self.s3 = self.session.client('s3')
        self.bucket = 'topskyhome'
        # 添加线程锁
        self._lock = threading.Lock()

    def generate_unique_filename(self, original_name):
        """生成唯一文件名"""
        ext = os.path.splitext(original_name)[1]
        return f"{uuid.uuid4().hex}{ext}"

    def upload_file(self, file_path=None, object_path=None, file_content=None):
        """上传文件到S3，支持文件路径或内容直接上传"""
        with self._lock:  # 使用线程锁保护上传操作
            try:
                if file_content is not None:
                    # 直接上传内容
                    self.s3.put_object(
                        Bucket=self.bucket,
                        Key=object_path,
                        Body=file_content
                    )
                else:
                    # 规范化文件路径（处理混合斜杠问题）
                    if file_path:
                        file_path = file_path.replace('\\', '/')
                    
                    # 检查文件是否存在
                    if not file_path or not os.path.exists(file_path):
                        print(f"错误: 文件不存在 {file_path}")
                        return None
                        
                    # 检查文件大小
                    try:
                        file_size = os.path.getsize(file_path)
                        if file_size == 0:
                            print(f"错误: 文件大小为0 {file_path}")
                            return None
                    except (OSError, IOError) as e:
                        print(f"检查文件大小出错: {e}")
                        return None
                        
                    print(f"开始上传文件到S3:")
                    print(f"本地文件: {file_path}")
                    print(f"文件大小: {file_size} 字节")
                    print(f"S3路径: {object_path}")
                    
                    # 上传文件
                    self.s3.upload_file(
                        file_path,
                        self.bucket,
                        object_path
                    )
                
                # 验证上传是否成功
                self.s3.head_object(Bucket=self.bucket, Key=object_path)
                s3_url = f"https://{self.bucket}.s3.{self.session.region_name}.amazonaws.com/{object_path}"
                print(f"成功上传到S3: {s3_url}")
                return s3_url
                        
            except Exception as e:
                print(f"S3上传错误: {str(e)}")
                return None

class MySQLImageCache:
    # 类级别的连接池，所有实例共享
    _pool = None
    _pool_lock = threading.Lock()
    
    def __init__(self):
        from dotenv import load_dotenv
        load_dotenv()
        self.builder_id = int(os.getenv('BUILDER_ID', 10))
        
        # 使用类级别的连接池，避免重复创建
        with MySQLImageCache._pool_lock:
            if MySQLImageCache._pool is None:
                dbconfig = {
                    "host": os.getenv('DB_LOG_HOST'),
                    "user": os.getenv('DB_LOG_USER'),
                    "password": os.getenv('DB_LOG_PASSWORD'),
                    "database": os.getenv('DB_LOG_NAME'),
                    "port": int(os.getenv('DB_LOG_PORT', 3306))
                }
                MySQLImageCache._pool = mysql.connector.pooling.MySQLConnectionPool(
                    pool_name="mypool",
                    pool_size=10,  # 增加连接池大小
                    **dbconfig
                )
        
        self.pool = MySQLImageCache._pool
        self._local = threading.local()
        self._lock = threading.Lock()

    def _get_connection(self):
        """获取数据库连接，自动重连"""
        # 检查现有连接
        if hasattr(self._local, 'conn') and self._local.conn is not None:
            try:
                # 如果连接有效，直接返回
                if self._local.conn.is_connected():
                    return self._local.conn
            except Exception:
                pass
            
            # 连接无效，显式关闭以归还给连接池（关键修复）
            try:
                self._local.conn.close()
            except Exception:
                pass
            self._local.conn = None

        # 获取新连接
        self._local.conn = self.pool.get_connection()
        return self._local.conn

    def _get_cursor(self):
        """获取游标，自动重连"""
        conn = self._get_connection()
        
        # 检查现有游标
        if hasattr(self._local, 'cursor') and self._local.cursor is not None:
            try:
                # 检查游标是否属于当前连接
                if getattr(self._local.cursor, 'connection', None) == conn:
                    return self._local.cursor
            except Exception:
                pass
                
            # 游标无效或连接已变更，关闭旧游标
            try:
                self._local.cursor.close()
            except Exception:
                pass
            self._local.cursor = None
            
        # 创建新游标
        self._local.cursor = conn.cursor(buffered=True)
        return self._local.cursor

    @property
    def cursor(self):
        """为了向后兼容，提供cursor属性访问"""
        return self._get_cursor()

    def get_s3_url_by_url(self, url):
        with self._lock:
            try:
                cursor = self._get_cursor()
                cursor.execute('SELECT s3_url FROM images_cache WHERE url=%s AND builder=%s', (url, self.builder_id))
                row = cursor.fetchone()
                return row[0] if row else None
            except Exception as e:
                print(f"查询URL缓存出错: {e}")
                if hasattr(self._local, 'conn'):
                    self._local.conn.rollback()
                return None

    def get_s3_url_by_md5(self, md5):
        with self._lock:
            try:
                cursor = self._get_cursor()
                cursor.execute('SELECT s3_url FROM images_cache WHERE md5=%s AND builder=%s', (md5, self.builder_id))
                row = cursor.fetchone()
                return row[0] if row else None
            except Exception as e:
                print(f"查询MD5缓存出错: {e}")
                if hasattr(self._local, 'conn'):
                    self._local.conn.rollback()
                return None

    def insert(self, url, md5, s3_url):
        with self._lock:
            try:
                cursor = self._get_cursor()
                sql = '''INSERT INTO images_cache (builder, url, md5, s3_url) VALUES (%s, %s, %s, %s)
                         ON DUPLICATE KEY UPDATE md5=VALUES(md5), s3_url=VALUES(s3_url)'''
                cursor.execute(sql, (self.builder_id, url, md5, s3_url))
                self._local.conn.commit()
            except Exception as e:
                print(f"插入缓存记录出错: {e}")
                if hasattr(self._local, 'conn'):
                    self._local.conn.rollback()

    def execute(self, sql, params=None, commit=False):
        with self._lock:
            try:
                cursor = self._get_cursor()
                cursor.execute(sql, params or ())
                if commit and hasattr(self._local, 'conn'):
                    self._local.conn.commit()
                return cursor
            except mysql.connector.Error as e:
                # 2055: Lost connection to MySQL server at ...
                if getattr(e, 'errno', None) == 2055:
                    print("[自动重连] 检测到2055错误，尝试重连...")
                    self._local.conn = self.pool.get_connection()
                    self._local.cursor = self._local.conn.cursor(buffered=True)
                    cursor = self._local.cursor
                    cursor.execute(sql, params or ())
                    if commit:
                        self._local.conn.commit()
                    return cursor
                else:
                    print(f"执行SQL出错: {e}")
                    if hasattr(self._local, 'conn'):
                        self._local.conn.rollback()
                    raise

    def close(self):
        """关闭数据库连接和游标"""
        if hasattr(self._local, 'cursor') and self._local.cursor is not None:
            try:
                self._local.cursor.close()
            except:
                pass
            self._local.cursor = None
            
        if hasattr(self._local, 'conn') and self._local.conn is not None:
            try:
                if self._local.conn.is_connected():
                    self._local.conn.close()
            except:
                pass
            self._local.conn = None

class ImageDownloader:
    def __init__(self):
        # 加载环境变量配置
        load_dotenv()
        # 初始化 S3 上传器
        self.s3_uploader = S3Uploader()
        # 存储不同域名的客户端
        self.rotator_clients = {}
        self.cache_db = MySQLImageCache()
        self._lock = threading.Lock()
    
    def get_rotator_client(self, url):
        """根据URL的域名获取或创建对应的RotatorClient"""
        try:
            parsed_url = urlparse(url)
            domain = parsed_url.netloc
            
            # 检查是否为有效的完整URL（必须有域名）
            if not domain:
                print(f"无效的URL或相对路径，跳过创建RotatorClient: {url}")
                return None
            
            # 如果已经有该域名的客户端，直接返回
            if domain in self.rotator_clients:
                return self.rotator_clients[domain]
            
            # 创建新的客户端
            print(f"为域名 {domain} 创建新的RotatorClient")
            client = SimpleRotatorClient(domain)
            if client.setup():
                self.rotator_clients[domain] = client
                print(f"成功创建 {domain} 的RotatorClient")
                return client
            else:
                print(f"为域名 {domain} 创建RotatorClient失败")
                return None
                
        except Exception as e:
            print(f"解析URL域名失败: {url}, 错误: {e}")
            return None

    def calc_md5(self, content):
        m = hashlib.md5()
        m.update(content)
        return m.hexdigest()

    def process_local_image(self, local_path, data):
        """处理本地图片文件，直接读取并上传到S3"""
        try:
            # 规范化路径 - 处理Windows和Unix风格的路径分隔符
            normalized_path = local_path.replace('\\', '/')
            if normalized_path.startswith('./'):
                normalized_path = normalized_path[2:]
            
            # 检查文件是否存在（尝试原始路径和规范化路径）
            if os.path.exists(local_path):
                file_path = local_path
            elif os.path.exists(normalized_path):
                file_path = normalized_path
            else:
                print(f"本地图片文件不存在: {local_path} (也尝试了: {normalized_path})")
                return None
            
            # 读取文件内容
            with open(file_path, 'rb') as f:
                original_content = f.read()
            
            if not original_content:
                print(f"本地图片文件为空: {file_path}")
                return None
            
            # 计算MD5
            md5 = self.calc_md5(original_content)
            
            # 查询缓存
            s3_url = self.cache_db.get_s3_url_by_md5(md5)
            if s3_url:
                print(f"[MD5缓存命中] 直接用S3: {s3_url}")
                self.cache_db.insert(local_path, md5, s3_url)
                return s3_url

            s3_url = self.cache_db.get_s3_url_by_url(local_path)
            if s3_url:
                print(f"[URL缓存命中] 直接用S3: {s3_url}")
                # 确保MD5也被记录到数据库
                self.cache_db.insert(local_path, md5, s3_url)
                return s3_url
            
            # 检查是否为SVG文件
            is_svg = file_path.lower().endswith('.svg')
            img_bytes = original_content
            
            if is_svg:
                try:
                    # SVG转换为PNG（保持透明背景）
                    png_bytes = cairosvg.svg2png(bytestring=original_content, output_width=1200)
                    if not png_bytes:
                        print(f"SVG转换失败: {file_path}")
                        return None
                    img_bytes = png_bytes
                    print(f"SVG转PNG成功: {file_path}")
                except Exception as e:
                    print(f"SVG转PNG失败: {e}")
                    return None
            
            # 生成S3路径
            filename = os.path.basename(file_path)
            if is_svg:
                # SVG文件转换后使用PNG扩展名
                base_name = os.path.splitext(filename)[0]
                filename = f"{base_name}.png"
            
            community_name = data.get('name', 'unknown').replace(' ', '_')
            community_name = re.sub(r'[^A-Za-z0-9_]', '', community_name)
            s3_object_path = f"community/{community_name}/{self.s3_uploader.generate_unique_filename(filename)}"
            
            # 上传到S3
            s3_url = self.s3_uploader.upload_file(file_content=img_bytes, object_path=s3_object_path)
            
            if s3_url:
                print(f"本地图片成功上传到S3: {file_path} -> {s3_url}")
                # 使用原始路径作为key，这样JSON中的路径可以被正确替换
                self.cache_db.insert(local_path, md5, s3_url)
                return s3_url
            else:
                print(f"本地图片S3上传失败: {file_path}")
                return None
                
        except Exception as e:
            print(f"处理本地图片失败: {local_path}, 错误: {e}")
            return None

    def download_image(self, url, json_file, data):
        """下载图片并上传到S3，使用内存处理避免文件系统竞争"""
        max_retries = 5
        retry_delay = 2
        img_bytes = None
        md5 = None
        original_content = None
        
        # 检查是否为本地图片路径
        # 处理Windows和Unix风格的路径分隔符
        normalized_url = url.replace('\\', '/')
        if (url.startswith('data/') or url.startswith('./data/') or 
            url.startswith('data\\') or url.startswith('.\\data\\') or 
            normalized_url.startswith('data/') or os.path.isfile(url) or os.path.isfile(normalized_url)):
            print(f"本地图片不要用API Gateway: {url}")
            return self.process_local_image(url, data)
        
        # 根据URL获取对应的客户端
        rotator_client = self.get_rotator_client(url)
        if not rotator_client:
            print(f"无法为URL创建客户端（可能是相对路径或无效URL）: {url}")
            return None
        
        for attempt in range(max_retries):
            try:
                response = rotator_client.get(url, max_retries=max_retries)
                if not response or not hasattr(response, 'status_code'):
                    print(f"无效的响应对象: {url}")
                    continue
                    
                current_endpoint = rotator_client.get_current_ip()
                
                if response.status_code == 200:
                    content_type = response.headers.get('Content-Type', '').lower()
                    is_svg = content_type == 'image/svg+xml' or url.lower().endswith('.svg')
                    
                    # 保存原始内容用于MD5计算
                    original_content = response.content
                    if not original_content:
                        print(f"下载内容为空: {url}")
                        return None

                    # 先计算原始内容的MD5
                    md5 = self.calc_md5(original_content)
                    
                    # 查询缓存
                    s3_url = self.cache_db.get_s3_url_by_md5(md5)
                    if s3_url:
                        print(f"[MD5缓存命中] 直接用S3: {s3_url}")
                        self.cache_db.insert(url, md5, s3_url)
                        return s3_url

                    s3_url = self.cache_db.get_s3_url_by_url(url)
                    if s3_url:
                        print(f"[URL缓存命中] 直接用S3: {s3_url}")
                        return s3_url
                    
                    if is_svg:
                        try:
                            # SVG转换为PNG（保持透明背景）
                            png_bytes = cairosvg.svg2png(bytestring=original_content, output_width=1200)
                            if not png_bytes:
                                print(f"SVG转换失败: {url}")
                                return None
                                
                            # 直接使用PNG格式，保持透明背景
                            img_bytes = png_bytes
                            print(f"SVG转PNG成功: {url}")
                        except Exception as e:
                            print(f"SVG转PNG失败: {e}")
                            return None
                    else:
                        img_bytes = original_content

                    print(f"成功下载: {url}")
                    print(f"API Gateway endpoint: {current_endpoint}")
                    
                    filename = os.path.basename(urlparse(url).path)
                    if not filename:
                        # 根据是否为SVG选择合适的扩展名
                        ext = ".png" if is_svg else ".jpg"
                        filename = f"{hash(url)}{ext}"
                    elif is_svg:
                        # SVG文件转换后使用PNG扩展名
                        base_name = os.path.splitext(filename)[0]
                        filename = f"{base_name}.png"
                    
                    community_name = data.get('name', 'unknown').replace(' ', '_')
                    community_name = re.sub(r'[^A-Za-z0-9_]', '', community_name)
                    s3_object_path = f"community/{community_name}/{self.s3_uploader.generate_unique_filename(filename)}"
                    
                    # 直接上传内存中的图片数据
                    s3_url = self.s3_uploader.upload_file(file_content=img_bytes, object_path=s3_object_path)
                    
                    if s3_url:
                        print(f"成功上传到S3: {s3_url}")
                        # 使用原始内容的MD5，确保对比的一致性
                        self.cache_db.insert(url, md5, s3_url)
                        return s3_url
                    else:
                        print(f"S3上传失败: {url}")
                        return None
                        
                elif response.status_code == 403:
                    print(f"访问被拒绝 {url}, 重试 {attempt + 1}/{max_retries}")
                    print(f"API Gateway endpoint: {current_endpoint}")
                    time.sleep(retry_delay * (attempt + 1))
                    continue
                else:
                    print(f"下载失败 {url}: HTTP {response.status_code}")
                    print(f"API Gateway endpoint: {current_endpoint}")
                    return None
                    
            except Exception as e:
                print(f"下载失败 {url}: {str(e)}")
                if attempt < max_retries - 1:
                    time.sleep(retry_delay * (attempt + 1))
                    continue
                return None
                
        return None

    def safe_file_move(self, src, dst):
        """安全地移动文件，支持跨磁盘操作"""
        try:
            # 首先尝试直接移动
            os.replace(src, dst)
        except OSError:
            try:
                # 如果直接移动失败（比如跨磁盘），则复制后删除
                shutil.copy2(src, dst)  # copy2 保留文件元数据
                os.unlink(src)  # 删除源文件
            except Exception as e:
                raise Exception(f"移动文件失败: {str(e)}")

    def check_existing_entities(self, data):
        """
        检查社区、户型、房源是否已经存在于数据库中
        
        Args:
            data: JSON数据
            
        Returns:
            dict: 包含已存在实体信息的字典
        """
        existing_info = {
            'community_exists': False,
            'community_uuid': None,
            'existing_floorplans': set(),
            'existing_properties': set()
        }
        
        main_connection = None
        cursor = None
        try:
            # 创建主数据库连接来查询已存在的实体
            import mysql.connector
            main_connection = mysql.connector.connect(
                host=os.getenv('DB_HOST'),
                user=os.getenv('DB_USER'),
                password=os.getenv('DB_PASSWORD'),
                database=os.getenv('DB_NAME'),
                port=int(os.getenv('DB_PORT', 3306)),
                buffered=True
            )
            
            # 检查社区是否存在（使用三层判断：URL → name+zip → name+address）
            name = (data.get('name', '') or '').strip().lower()
            address = (data.get('address', '') or '').strip().lower()
            url = (data.get('url', '') or '').strip()
            
            # 从 location 对象中获取 zip_code
            location = data.get('location', {})
            zip_code = (location.get('zip', '') or '').strip()
            
            cursor = main_connection.cursor(buffered=True)
            community_row = None
            
            # 获取 builder_id
            builder_id = self.cache_db.builder_id
            
            # 1. 优先用 URL + builder 判断
            if url:
                cursor.execute("""SELECT uuid FROM community WHERE website = %s AND builder = %s""", (url, builder_id))
                community_row = cursor.fetchone()
                if community_row:
                    print(f"通过URL+builder找到已存在社区: {url}")
            
            # 2. 如果URL没找到，用 name + zip + builder 判断
            if not community_row and name and zip_code:
                cursor.execute("""SELECT uuid FROM community WHERE LOWER(TRIM(name)) = %s AND zip = %s AND builder = %s""", (name, zip_code, builder_id))
                community_row = cursor.fetchone()
                if community_row:
                    print(f"通过name+zip+builder找到已存在社区: {name} + {zip_code}")
            
            # 3. 如果还没找到，用 name + address + builder 判断
            if not community_row and name and address:
                cursor.execute("""SELECT uuid FROM community WHERE LOWER(TRIM(name)) = %s AND LOWER(TRIM(address)) = %s AND builder = %s""", (name, address, builder_id))
                community_row = cursor.fetchone()
                if community_row:
                    print(f"通过name+address+builder找到已存在社区: {name} + {address}")
            
            if community_row:
                existing_info['community_exists'] = True
                existing_info['community_uuid'] = community_row[0]
                print(f"社区已存在: {existing_info['community_uuid']}")
                
                # 检查已存在的户型
                cursor.execute(
                    "SELECT name FROM floorplan WHERE community_uuid = %s",
                    (existing_info['community_uuid'],)
                )
                existing_floorplans = cursor.fetchall()
                existing_info['existing_floorplans'] = {fp[0] for fp in existing_floorplans if fp[0]}
                print(f"已存在户型: {len(existing_info['existing_floorplans'])} 个")
                
                # 检查已存在的房源
                cursor.execute(
                    "SELECT title FROM property WHERE community_uuid = %s",
                    (existing_info['community_uuid'],)
                )
                existing_properties = cursor.fetchall()
                existing_info['existing_properties'] = {prop[0] for prop in existing_properties if prop[0]}
                print(f"已存在房源: {len(existing_info['existing_properties'])} 个")
            else:
                print("新社区，需要处理所有图片")
                
        except Exception as e:
            print(f"检查已存在实体失败: {e}")
        finally:
            # 确保连接和游标被关闭
            if cursor:
                try:
                    cursor.close()
                except:
                    pass
            if main_connection:
                try:
                    main_connection.close()
                except:
                    pass
            
        return existing_info

    def _has_images_in_db(self, real_id, image_type):
        """
        检查指定实体是否已有图片入库
        
        Args:
            real_id: 实体UUID（社区/户型/房源）
            image_type: 图片类型（'COMMUNITY'/'FLOORPLAN'/'PROPERTY'）
            
        Returns:
            bool: True表示已有图片，False表示无图片
        """
        main_connection = None
        cursor = None
        try:
            import mysql.connector
            main_connection = mysql.connector.connect(
                host=os.getenv('DB_HOST'),
                user=os.getenv('DB_USER'),
                password=os.getenv('DB_PASSWORD'),
                database=os.getenv('DB_NAME'),
                port=int(os.getenv('DB_PORT', 3306)),
                buffered=True
            )
            cursor = main_connection.cursor(buffered=True)
            cursor.execute(
                "SELECT COUNT(*) FROM image_listing WHERE real_id=%s AND image_type=%s",
                (real_id, image_type)
            )
            count = cursor.fetchone()[0]
            return count > 0
        except Exception as e:
            print(f"检查图片是否存在失败: {e}")
            return False
        finally:
            # 确保连接和游标被关闭
            if cursor:
                try:
                    cursor.close()
                except:
                    pass
            if main_connection:
                try:
                    main_connection.close()
                except:
                    pass
    
    def should_process_images(self, data, existing_info):
        """
        判断是否需要处理图片
        
        Args:
            data: JSON数据
            existing_info: 已存在实体信息
            
        Returns:
            dict: 需要处理的图片URL集合
        """
        image_urls_to_process = {
            'community_images': set(),
            'floorplan_images': set(),
            'property_images': set()
        }
        
        # 1. 社区图片 - 如果社区不存在或已存在但无图片，则处理社区图片
        if not existing_info['community_exists']:
            if 'images' in data and isinstance(data['images'], list):
                image_urls_to_process['community_images'].update(data['images'])
                print(f"新社区，需要处理社区图片: {len(image_urls_to_process['community_images'])} 个")
        elif existing_info['community_uuid'] and not self._has_images_in_db(existing_info['community_uuid'], 'COMMUNITY'):
            if 'images' in data and isinstance(data['images'], list):
                image_urls_to_process['community_images'].update(data['images'])
                print(f"社区已存在但无图片，需要处理社区图片: {len(image_urls_to_process['community_images'])} 个")
        else:
            print("社区已存在且有图片，跳过社区图片处理")
            
        # 1.5 planList中的图片 - 每次都要处理，不管社区是否存在
        if 'planList' in data and isinstance(data['planList'], list):
            image_urls_to_process['community_images'].update(data['planList'])
            print(f"planList图片每次都处理: {len(data['planList'])} 个")
        
        # 2. 户型图片 - 处理新户型或已存在但无图片的户型
        if 'homeplans' in data and existing_info['community_uuid']:
            # 获取所有户型的UUID映射
            main_connection = None
            cursor = None
            try:
                import mysql.connector
                main_connection = mysql.connector.connect(
                    host=os.getenv('DB_HOST'),
                    user=os.getenv('DB_USER'),
                    password=os.getenv('DB_PASSWORD'),
                    database=os.getenv('DB_NAME'),
                    port=int(os.getenv('DB_PORT', 3306)),
                    buffered=True
                )
                cursor = main_connection.cursor(buffered=True)
                cursor.execute(
                    "SELECT name, uuid FROM floorplan WHERE community_uuid = %s",
                    (existing_info['community_uuid'],)
                )
                floorplan_uuid_map = {name: uuid for name, uuid in cursor.fetchall()}
            except Exception as e:
                print(f"获取户型UUID映射失败: {e}")
                floorplan_uuid_map = {}
            finally:
                # 确保连接和游标被关闭
                if cursor:
                    try:
                        cursor.close()
                    except:
                        pass
                if main_connection:
                    try:
                        main_connection.close()
                    except:
                        pass
            
            for plan in data['homeplans']:
                plan_name = plan.get('name', '')
                if plan_name not in existing_info['existing_floorplans']:
                    # 新户型，需要处理图片
                    if 'floorplan_images' in plan and plan['floorplan_images'] is not None:
                        for img in plan['floorplan_images']:
                            if isinstance(img, str):
                                image_urls_to_process['floorplan_images'].add(img)
                            elif isinstance(img, dict) and 'image_url' in img:
                                image_urls_to_process['floorplan_images'].add(img['image_url'])
                    print(f"新户型 '{plan_name}' 需要处理图片")
                elif plan_name in floorplan_uuid_map:
                    # 已存在的户型，检查是否有图片
                    floorplan_uuid = floorplan_uuid_map[plan_name]
                    if not self._has_images_in_db(floorplan_uuid, 'FLOORPLAN'):
                        if 'floorplan_images' in plan and plan['floorplan_images'] is not None:
                            for img in plan['floorplan_images']:
                                if isinstance(img, str):
                                    image_urls_to_process['floorplan_images'].add(img)
                                elif isinstance(img, dict) and 'image_url' in img:
                                    image_urls_to_process['floorplan_images'].add(img['image_url'])
                        print(f"户型 '{plan_name}' 已存在但无图片，需要处理图片")
                    else:
                        print(f"户型 '{plan_name}' 已存在且有图片，跳过图片处理")
                else:
                    print(f"户型 '{plan_name}' 已存在，跳过图片处理")
        
        print(f"需要处理户型图片: {len(image_urls_to_process['floorplan_images'])} 个")
        
        # 3. 房源图片 - 处理新房源或已存在但无图片的房源
        if 'homesites' in data and existing_info['community_uuid']:
            # 获取所有房源的UUID映射
            main_connection = None
            cursor = None
            try:
                import mysql.connector
                main_connection = mysql.connector.connect(
                    host=os.getenv('DB_HOST'),
                    user=os.getenv('DB_USER'),
                    password=os.getenv('DB_PASSWORD'),
                    database=os.getenv('DB_NAME'),
                    port=int(os.getenv('DB_PORT', 3306)),
                    buffered=True
                )
                cursor = main_connection.cursor(buffered=True)
                cursor.execute(
                    "SELECT title, uuid FROM property WHERE community_uuid = %s",
                    (existing_info['community_uuid'],)
                )
                property_uuid_map = {title: uuid for title, uuid in cursor.fetchall()}
            except Exception as e:
                print(f"获取房源UUID映射失败: {e}")
                property_uuid_map = {}
            finally:
                # 确保连接和游标被关闭
                if cursor:
                    try:
                        cursor.close()
                    except:
                        pass
                if main_connection:
                    try:
                        main_connection.close()
                    except:
                        pass
            
            for site in data['homesites']:
                # 房源标题可能在不同字段中
                property_title = (site.get('name') or site.get('title') or 
                                site.get('address', '') or '').strip()
                
                if property_title not in existing_info['existing_properties']:
                    # 新房源，需要处理图片
                    if 'images' in site and isinstance(site['images'], list):
                        image_urls_to_process['property_images'].update(
                            url for url in site['images'] if url is not None
                        )
                    print(f"新房源 '{property_title}' 需要处理图片")
                elif property_title in property_uuid_map:
                    # 已存在的房源，检查是否有图片
                    property_uuid = property_uuid_map[property_title]
                    if not self._has_images_in_db(property_uuid, 'PROPERTY'):
                        if 'images' in site and isinstance(site['images'], list):
                            image_urls_to_process['property_images'].update(
                                url for url in site['images'] if url is not None
                            )
                        print(f"房源 '{property_title}' 已存在但无图片，需要处理图片")
                    else:
                        print(f"房源 '{property_title}' 已存在且有图片，跳过图片处理")
                else:
                    print(f"房源 '{property_title}' 已存在，跳过图片处理")
        
        print(f"需要处理房源图片: {len(image_urls_to_process['property_images'])} 个")
        
        return image_urls_to_process

    def process_json_file(self, json_file):
        output_dir = 'output'
        os.makedirs(output_dir, exist_ok=True)
        output_path = os.path.join(output_dir, os.path.basename(json_file))
        
        with open(json_file, 'r', encoding='utf-8') as f:
            data = json.load(f)
            
        # 检查已存在的实体
        existing_info = self.check_existing_entities(data)
        
        # 判断需要处理的图片
        images_to_process = self.should_process_images(data, existing_info)
        
        # 合并所有需要处理的图片URL
        image_urls = set()
        image_urls.update(images_to_process['community_images'])
        image_urls.update(images_to_process['floorplan_images'])
        image_urls.update(images_to_process['property_images'])
        
        print(f"总共需要处理图片: {len(image_urls)} 个")
        
        # URL到S3 URL的映射
        url_to_s3 = {}
        
        # 收集所有JSON中的图片URL（用于URL替换）
        all_image_urls = set()
        
        # 1. 顶层images数组
        if 'images' in data and isinstance(data['images'], list):
            all_image_urls.update(data['images'])
        
        # 1.5 planList中的图片
        if 'planList' in data and isinstance(data['planList'], list):
            all_image_urls.update(data['planList'])

        # 2. homeplans中的图片
        if 'homeplans' in data:
            for plan in data['homeplans']:
                if 'floorplan_images' in plan and plan['floorplan_images'] is not None:
                    for img in plan['floorplan_images']:
                        if isinstance(img, str):
                            all_image_urls.add(img)
                        elif isinstance(img, dict) and 'image_url' in img:
                            all_image_urls.add(img['image_url'])
                            
        # 3. homesites中的图片
        if 'homesites' in data:
            for site in data['homesites']:
                if 'images' in site and isinstance(site['images'], list):
                    all_image_urls.update(url for url in site['images'] if url is not None)
        
        # 处理所有图片URL的映射
        for url in all_image_urls:
            if url:  # 确保URL不为空
                try:
                    # 先检查缓存中是否已有S3 URL
                    cached_s3_url = self.cache_db.get_s3_url_by_url(url)
                    if cached_s3_url:
                        url_to_s3[url] = cached_s3_url
                        if url in image_urls:
                            print(f"[URL已存在缓存，跳过下载上传] {url}")
                        else:
                            print(f"[已存在实体的图片，使用缓存URL] {url}")
                        continue
                    
                    # 如果URL在需要处理的列表中，则下载上传
                    if url in image_urls:
                        s3_url = self.download_image(url, json_file, data)
                        if s3_url:
                            url_to_s3[url] = s3_url
                            print(f"新上传URL映射: {url} -> {s3_url}")
                        else:
                            print(f"图片下载或上传失败，跳过该图片: {url}")
                    else:
                        print(f"[跳过已存在实体的图片，但缓存中无URL] {url}")
                        
                except Exception as e:
                    print(f"图片处理异常，跳过该图片: {url}, 错误: {e}")

        # 替换JSON中的URL
        def replace_urls_in_dict(obj):
            if isinstance(obj, dict):
                for key, value in obj.items():
                    if isinstance(value, str) and value in url_to_s3:
                        print(f"替换URL: {value} -> {url_to_s3[value]}")
                        obj[key] = url_to_s3[value]
                    elif isinstance(value, (dict, list)):
                        replace_urls_in_dict(value)
            elif isinstance(obj, list):
                if all(isinstance(x, str) for x in obj):  # 处理字符串数组
                    for i, url in enumerate(obj):
                        if url in url_to_s3:
                            print(f"替换数组URL: {url} -> {url_to_s3[url]}")
                            obj[i] = url_to_s3[url]
                else:
                    for item in obj:
                        replace_urls_in_dict(item)

        # 替换所有URL
        replace_urls_in_dict(data)
        
        try:
            # 直接保存JSON到输出目录
            with open(output_path, 'w', encoding='utf-8') as f:
                json.dump(data, f, indent=2, ensure_ascii=False)
            
            # 上传JSON到S3
            s3_json_path = f"community/json/{os.path.basename(output_path)}"
            s3_json_url = self.s3_uploader.upload_file(file_path=output_path, object_path=s3_json_path)
            
            if not s3_json_url:
                raise Exception("JSON文件上传S3失败")
                
            print(f"JSON文件已上传到S3: {s3_json_url}")
            
            # 导入数据库并更新缓存表
            try:
                # 导入ImportBuilderCommunities2DB模块并调用完整导入函数
                import ImportBuilderCommunities2DB
                success = ImportBuilderCommunities2DB.import_and_update_cache(output_path, data, s3_json_url)
                if not success:
                    print(f"导入或缓存更新失败: {output_path}")
            except Exception as e:
                print(f"导入流程失败: {e}")
                
        except Exception as e:
            print(f"处理JSON文件失败: {e}")
            raise

    def run(self):
        try:
            source_dir = 'data/ashtonwoods/json'
            if not os.path.exists(source_dir):
                print(f"目录不存在: {source_dir}")
                return
                
            json_files = [os.path.join(source_dir, f) for f in os.listdir(source_dir) if f.endswith('.json')]
            if not json_files:
                print(f"未找到任何JSON文件于: {source_dir}")
                return
                
            for json_file in json_files:
                print(f"开始处理: {json_file}")
                self.process_json_file(json_file)
                
        finally:
            self.close()

    def close(self):
        """关闭资源"""
        # 关闭所有RotatorClient
        for domain, client in self.rotator_clients.items():
            try:
                if hasattr(client, 'close'):
                    client.close()
                print(f"已关闭 {domain} 的RotatorClient")
            except Exception as e:
                print(f"关闭 {domain} 的RotatorClient时出错: {e}")
                print("这通常不会影响程序功能，可能是网络或权限问题导致的API清理失败")
        
        self.rotator_clients.clear()
        
        # 轻量清理：只清理失败端点，保留Gateway缓存供后续使用
        try:
            SimpleRotatorClient.cleanup_all_gateways(force_shutdown=False)
            print("✓ 已执行轻量清理，Gateway缓存已保留")
        except Exception as e:
            print(f"清理Gateway缓存时出错: {e}")
        
        if hasattr(self, 'cache_db'):
            self.cache_db.close()

if __name__ == "__main__":
    import argparse
    import signal
    import atexit
    
    parser = argparse.ArgumentParser(description="图片下载与S3上传工具")
    parser.add_argument('json_file', nargs='?', help='要处理的单个JSON文件路径')
    args = parser.parse_args()
    
    downloader = None
    
    def cleanup_handler(signum=None, frame=None):
        """信号处理函数，确保程序退出时清理资源"""
        if downloader:
            print("\n正在清理资源...")
            downloader.close()
            # 程序完全结束时进行强制清理
            try:
                SimpleRotatorClient.cleanup_all_gateways(force_shutdown=True)
                print("✓ 程序结束，已执行完全清理")
            except Exception as e:
                print(f"完全清理时出错: {e}")
        if signum:
            print(f"程序收到信号 {signum}，正常退出")
            sys.exit(0)
    
    # 注册信号处理器
    signal.signal(signal.SIGINT, cleanup_handler)   # Ctrl+C
    signal.signal(signal.SIGTERM, cleanup_handler)  # 终止信号
    
    # 注册退出处理器
    atexit.register(cleanup_handler)
    
    try:
        downloader = ImageDownloader()
        if args.json_file:
            downloader.process_json_file(args.json_file)
        else:
            downloader.run()
    except KeyboardInterrupt:
        print("\n程序被用户中断")
    except Exception as e:
        print(f"程序执行出错: {e}")
    finally:
        if downloader:
            downloader.close()
