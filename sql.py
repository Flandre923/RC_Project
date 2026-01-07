from sqlalchemy import Column, String, JSON, DateTime, Integer, create_engine
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker
import datetime

Base = declarative_base()


class DeadLetterTask(Base):
    __tablename__ = 'dead_letter_tasks'

    id = Column(Integer, primary_key=True)
    task_id = Column(String(64), unique=True)
    vendor_id = Column(String(32), index=True)
    target_url = Column(String(255))
    payload = Column(JSON)  # 存储完整的 args 和 kwargs
    error_msg = Column(String(500))
    created_at = Column(DateTime, default=datetime.datetime.utcnow)
    status = Column(String(20), default="PENDING")  # PENDING, REPLAYED


# 数据库连接配置
engine = create_engine('postgresql://user:pass@localhost/dbname')
SessionLocal = sessionmaker(bind=engine)