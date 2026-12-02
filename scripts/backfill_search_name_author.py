"""
一次性補資料：替 Solr taxa core 既有的學名文件補上
    search_name_author / search_name_with_author / search_name_wo_rank_with_author

- 只處理 taxon_name_id:* 的文件（學名列），中文名列不動
- 用 atomic set 依 id 更新，不碰 DB 業務資料表，可重複執行
- 欄位算法與 update-service utils/solr_rows.py 的 add_search_name_author_fields 相同，
  normalize_search_text 與 update-service、taicol-web 相同；三邊修改時要一起改
- 用完即可刪除

執行（在 taicol-api container 內、專案根目錄）：
    python scripts/backfill_search_name_author.py --dry-run --limit 20   # 只印出前 20 筆，不寫入
    python scripts/backfill_search_name_author.py --limit 1000           # 只更新前 1000 筆
    python scripts/backfill_search_name_author.py                        # 全部更新
"""

import argparse
import html
import os
import re
import sys
import time
import unicodedata

import pymysql

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from conf.settings import env, SOLR_PREFIX  # noqa: E402
from api.services._03_update_solr import BatchOptimizedSolrTaxonUpdater  # noqa: E402

FIELDS = ['search_name_author', 'search_name_with_author', 'search_name_wo_rank_with_author']

db_settings = {
    "host": env('DB_HOST'),
    "port": int(env('DB_PORT')),
    "user": env('DB_USER'),
    "password": env('DB_PASSWORD'),
    "database": env('DB_DBNAME'),
}


# ---------- 與 update-service / taicol-web 相同 ----------
_SEARCH_CHAR_MAP = str.maketrans({
    'ø': 'o', 'Ø': 'O', 'æ': 'ae', 'Æ': 'AE', 'œ': 'oe', 'Œ': 'OE',
    'ł': 'l', 'Ł': 'L', 'ß': 'ss', 'đ': 'd', 'Đ': 'D', 'ı': 'i',
    '’': "'", '‘': "'", 'ʼ': "'", '`': "'",
})


def normalize_search_text(text):
    """搜尋用字串：去 HTML 標籤／實體、去重音、合併空白。只用在學名（非中文）。"""
    if not text:
        return ''
    text = html.unescape(re.sub(r'<[^>]+>', '', str(text)))
    text = unicodedata.normalize('NFKD', text)
    text = ''.join(c for c in text if not unicodedata.combining(c))
    text = text.translate(_SEARCH_CHAR_MAP)
    return ' '.join(text.split())


def build_field_map():
    """{taxon_name_id: {三個欄位}}，算法同 update-service add_search_name_author_fields"""
    conn = pymysql.connect(**db_settings)
    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                SELECT tn.id, tn.name, tn.search_name, an.name_author
                FROM taxon_names tn
                LEFT JOIN api_names an ON tn.id = an.taxon_name_id
                WHERE tn.deleted_at IS NULL
            """)
            names = {r[0]: {'simple_name': r[1], 'search_name_wo_rank': r[2], 'name_author': r[3]}
                     for r in cursor.fetchall()}
            cursor.execute(
                "SELECT taxon_name_id, parent_taxon_name_id FROM taxon_name_hybrid_parent "
                "ORDER BY taxon_name_id, `order`"
            )
            hybrid_parent_map = {}
            for name_id, parent_id in cursor.fetchall():
                if parent_id in names:
                    hybrid_parent_map.setdefault(name_id, []).append(parent_id)
    finally:
        conn.close()

    def join(*parts):
        return ' '.join(p for p in parts if p)

    field_map = {}
    for name_id, m in names.items():
        parents = hybrid_parent_map.get(name_id)
        if parents:
            pms = [names[p] for p in parents]
            with_author = ' × '.join(join(p['simple_name'], p['name_author']) for p in pms)
            wo_rank_with_author = ' '.join(join(p['search_name_wo_rank'], p['name_author']) for p in pms)
            author = None
        else:
            author = m['name_author'] or None
            with_author = join(m['simple_name'], author)
            wo_rank_with_author = join(m['search_name_wo_rank'], author)
        field_map[name_id] = {
            'search_name_author': author,
            'search_name_with_author': normalize_search_text(with_author) or None,
            'search_name_wo_rank_with_author': normalize_search_text(wo_rank_with_author) or None,
        }
    print(f"學名 {len(field_map)} 筆，其中雜交公式名 {len(hybrid_parent_map)} 筆")
    return field_map


def iter_solr_docs(updater, rows=5000):
    """以 cursorMark 逐批取出所有學名文件的 id / taxon_name_id"""
    cursor_mark = '*'
    while True:
        resp = updater.session.get(updater.select_url, params={
            'q': 'taxon_name_id:*',
            'fl': 'id,taxon_name_id',
            'sort': 'id asc',
            'rows': rows,
            'cursorMark': cursor_mark,
            'wt': 'json',
        }, timeout=120)
        resp.raise_for_status()
        data = resp.json()
        yield from data['response']['docs']
        next_mark = data.get('nextCursorMark')
        if not next_mark or next_mark == cursor_mark:
            break
        cursor_mark = next_mark


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--dry-run', action='store_true', help='只印出要更新的內容，不寫入 Solr')
    parser.add_argument('--limit', type=int, default=None, help='只處理前 N 筆文件（測試用）')
    parser.add_argument('--batch-size', type=int, default=2000)
    args = parser.parse_args()

    start = time.time()
    field_map = build_field_map()

    updater = BatchOptimizedSolrTaxonUpdater(solr_base_url=SOLR_PREFIX, core_name='taxa')

    batch, total, missing = [], 0, 0
    for doc in iter_solr_docs(updater):
        if args.limit is not None and total >= args.limit:
            break
        fields = field_map.get(int(doc['taxon_name_id']))
        if fields is None:
            # 學名已刪除但 Solr 還留著（例如 is_deleted 的 taxon），欄位清空
            missing += 1
            fields = dict.fromkeys(FIELDS)
        # set None = 移除該欄位，重複執行時能清掉舊值
        update = {'id': doc['id'], **{k: {'set': v} for k, v in fields.items()}}
        total += 1
        if args.dry_run:
            print(doc['taxon_name_id'], fields)
            continue
        batch.append(update)
        if len(batch) >= args.batch_size:
            if not updater._batch_atomic_update(batch, auto_commit=False):
                sys.exit(f"更新失敗，已處理 {total} 筆；可直接重跑")
            batch = []
            print(f"已更新 {total} 筆")

    if batch and not args.dry_run:
        if not updater._batch_atomic_update(batch, auto_commit=False):
            sys.exit(f"更新失敗，已處理 {total} 筆；可直接重跑")

    if not args.dry_run:
        updater.session.post(updater.update_url, data=b'{"commit": {}}', timeout=300).raise_for_status()

    print(f"完成：{total} 筆（DB 查無學名 {missing} 筆），耗時 {time.time() - start:.1f} 秒"
          + ('（dry-run，未寫入）' if args.dry_run else ''))


if __name__ == '__main__':
    main()
