// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "TimberSaw/table.h"
#include "util/scan_rdma_stats.h"

#include "db/table_cache.h"

#include <string>

#include "TimberSaw/cache.h"
#include "TimberSaw/comparator.h"
#include "TimberSaw/env.h"
#include "TimberSaw/filter_policy.h"
#include "TimberSaw/options.h"


#include "table/filter_block.h"
#include "table/format.h"
#include "table/two_level_iterator.h"
#include "util/coding.h"

#include "full_filter_block.h"
#include "byte_addressable_RA_iterator.h"
#include "byte_addressable_SEQ_iterrator.h"

namespace TimberSaw {

//thread_local ibv_mr*  Table::Rep::mr_addr = nullptr;
//TODO: Make it compatible with multi-node setup.
Status Table::Open(const Options& options, Table** table,
                   const std::shared_ptr<RemoteMemTableMetaData>& Remote_table_meta) {
  ScanRdmaPhaseScope scan_table_open_phase(ScanRdmaPhase::TableOpen);
  *table = nullptr;


  // Read the index block
  Status s = Status::OK();
  BlockContents index_block_contents;
  ReadOptions opt;
  if (options.paranoid_checks) {
    opt.verify_checksums = true;
  }
  const auto& index_blocks = Remote_table_meta->remote_dataindex_mrs;
  if (index_blocks.empty()) {
    return Status::Corruption("SST is missing its remote index block");
  }
  ibv_mr* remote_mr = index_blocks.begin()->second;
  s = ReadDataIndexBlock(
      remote_mr, opt,
      &index_block_contents, Remote_table_meta->shard_target_node_id);

  if (s.ok()) {
    // We've successfully read the footer and the index block: we're
    // ready to serve requests.
    Block* index_block;
    if (remote_mr->length < INDEX_BLOCK_SMALL){
      index_block = new Block(index_block_contents, IndexBlock_Small);

    } else{
      index_block = new Block(index_block_contents, IndexBlock);

    }
    Rep* rep = new Table::Rep(options);
//    rep->options = options;
//    rep->file = file;
    rep->remote_table = Remote_table_meta;
//    rep->metaindex_handle = footer.metaindex_handle();
    rep->index_block = index_block;
    assert(rep->index_block->size() > 0);
    rep->cache_id = (options.block_cache ? options.block_cache->NewId() : 0);
//    rep->filter_data = nullptr;
    rep->filter = nullptr;

    *table = new Table(rep);
    (*table)->ReadFilter();
//    (*table)->ReadMeta(footer);
  }else{
    assert(false);
  }

  return s;
}

void Table::ReadFilter() {
  if (rep->options.filter_policy == nullptr) {
    return;  // Do not need any metadata
  }
  // We might want to unify with ReadDataBlock() if we start
  // requiring checksum verification in Table::Open.
  ReadOptions opt;
  if (rep->options.paranoid_checks) {
    opt.verify_checksums = true;
  }
  BlockContents block;
  auto table_meta_data = rep->remote_table.lock();
  if (!table_meta_data || table_meta_data->remote_filter_mrs.empty()) {
    return;
  }
  if (!ReadFilterBlock(
           table_meta_data->remote_filter_mrs.begin()->second, opt,
           &block, table_meta_data->shard_target_node_id)
           .ok()) {
    return;
  }
//  if (block.heap_allocated) {
//    rep_->filter_data = block.data.data();  // Will need to delete later
//  }
  rep->filter = new FullFilterBlockReader(
      block.data, rep->remote_table.lock()->rdma_mg, Compute);
}

Table::~Table() {
//  printf("garbage collect the local cache of table %lu", rep->cache_id);
  delete rep;
}


static void DeleteBlock(void* arg, void* ignored) {
  delete reinterpret_cast<Block*>(arg);
}

static void DeleteCachedBlock(const Slice& key, void* value) {
  Block* block = reinterpret_cast<Block*>(value);
  delete block;
}
static void ReleaseBlock(void* arg, void* h) {
  Cache* cache = reinterpret_cast<Cache*>(arg);
  Cache::Handle* handle = reinterpret_cast<Cache::Handle*>(h);
  cache->Release(handle);
}


// Convert an index iterator value (i.e., an encoded BlockHandle)
// into an iterator over the contents of the corresponding block.
// Note the block reader no does not support muliti compute nodes.
Iterator* Table::BlockReader(void* arg, const ReadOptions& options,
                             const Slice& index_value) {
  Table* table = reinterpret_cast<Table*>(arg);
  Cache* block_cache = table->rep->options.block_cache;
  Block* block = nullptr;
  Cache::Handle* cache_handle = nullptr;

  BlockHandle handle;
  Slice input = index_value;
  Status s = handle.DecodeFrom(&input);
  // We intentionally allow extra stuff in index_value so that we
  // can add more features in the future.

  if (s.ok()) {
    BlockContents contents;
    if (block_cache != nullptr) {
//      printf("There is a table_cache!!\n");
      char cache_key_buffer[16];
      EncodeFixed64(cache_key_buffer, table->rep->cache_id);
      EncodeFixed64(cache_key_buffer + 8, handle.offset());
      Slice key(cache_key_buffer, sizeof(cache_key_buffer));
#ifdef PROCESSANALYSIS
      auto start = std::chrono::high_resolution_clock::now();
#endif
      cache_handle = block_cache->Lookup(key);
#ifdef PROCESSANALYSIS
      auto stop = std::chrono::high_resolution_clock::now();
      auto lookup_duration = std::chrono::duration_cast<std::chrono::nanoseconds>(stop - start);
#endif
      if (cache_handle != nullptr) {
        block = reinterpret_cast<Block*>(block_cache->Value(cache_handle));
//        printf("Cache hit\n");
#ifdef PROCESSANALYSIS
        TableCache::cache_hit.fetch_add(1);
        TableCache::cache_hit_look_up_time.fetch_add(lookup_duration.count());
#endif
      } else {
#ifdef PROCESSANALYSIS
        TableCache::cache_miss.fetch_add(1);
//        if(TableCache::cache_miss < TableCache::not_filtered){
//          printf("warning\n");
//        };
        start = std::chrono::high_resolution_clock::now();

#endif
        auto meta_ptr = table->rep->remote_table.lock();

        s = ReadDataBlock(&meta_ptr->remote_data_mrs,
                          options, handle, &contents, meta_ptr->shard_target_node_id);
#ifdef PROCESSANALYSIS
        stop = std::chrono::high_resolution_clock::now();
        auto blockfetch_duration = std::chrono::duration_cast<std::chrono::nanoseconds>(stop - start);
        TableCache::cache_miss_block_fetch_time.fetch_add(blockfetch_duration.count());
#endif

        if (s.ok()) {
          block = new Block(contents, DataBlock);
          if (options.fill_cache) {
            cache_handle = block_cache->Insert(key, block, block->size(),
                                               &DeleteCachedBlock);
          }
        }
      }
    } else {
//      printf("NO table_cache found!!\n");
      auto meta_ptr = table->rep->remote_table.lock();
      s = ReadDataBlock(&meta_ptr->remote_data_mrs,
                        options, handle, &contents, meta_ptr->shard_target_node_id);
      if (s.ok()) {
        block = new Block(contents, DataBlock);
      }
    }
  }

  Iterator* iter;
  if (block != nullptr) {
    iter = block->NewIterator(table->rep->options.comparator);
    if (cache_handle == nullptr) {
      iter->RegisterCleanup(&DeleteBlock, block, nullptr);
    } else {
      // Realease the table_cache handle when we delete the block iterator
      iter->RegisterCleanup(&ReleaseBlock, block_cache, cache_handle);
    }
  } else {
    iter = NewErrorIterator(s);
  }
  iter->SeekToFirst();
//  DEBUG_arg("First key after the block create %s", iter->key().ToString().c_str());
  return iter;
}

Iterator* Table::BlockReader_async(void* arg, const ReadOptions& options,
                             const Slice& index_value) {
  Table* table = reinterpret_cast<Table*>(arg);
  Cache* block_cache = table->rep->options.block_cache;
  Block* block = nullptr;
  Cache::Handle* cache_handle = nullptr;

  BlockHandle handle;
  Slice input = index_value;
  Status s = handle.DecodeFrom(&input);
  // We intentionally allow extra stuff in index_value so that we
  // can add more features in the future.

  if (s.ok()) {
    BlockContents contents;
    if (block_cache != nullptr) {
      //      printf("There is a table_cache!!\n");
      char cache_key_buffer[16];
      EncodeFixed64(cache_key_buffer, table->rep->cache_id);
      EncodeFixed64(cache_key_buffer + 8, handle.offset());
      Slice key(cache_key_buffer, sizeof(cache_key_buffer));
#ifdef PROCESSANALYSIS
      auto start = std::chrono::high_resolution_clock::now();
#endif
      cache_handle = block_cache->Lookup(key);
#ifdef PROCESSANALYSIS
      auto stop = std::chrono::high_resolution_clock::now();
      auto lookup_duration = std::chrono::duration_cast<std::chrono::nanoseconds>(stop - start);
#endif
      if (cache_handle != nullptr) {
        block = reinterpret_cast<Block*>(block_cache->Value(cache_handle));
//        printf("Cache hit\n");
#ifdef PROCESSANALYSIS
        TableCache::cache_hit.fetch_add(1);
        TableCache::cache_hit_look_up_time.fetch_add(lookup_duration.count());
#endif
      } else {
#ifdef PROCESSANALYSIS
        TableCache::cache_miss.fetch_add(1);
        //        if(TableCache::cache_miss < TableCache::not_filtered){
        //          printf("warning\n");
        //        };
        start = std::chrono::high_resolution_clock::now();

#endif
        s = ReadDataBlock(&table->rep->remote_table.lock()->remote_data_mrs,
                          options, handle, &contents, 0);
#ifdef PROCESSANALYSIS
        stop = std::chrono::high_resolution_clock::now();
        auto blockfetch_duration = std::chrono::duration_cast<std::chrono::nanoseconds>(stop - start);
        TableCache::cache_miss_block_fetch_time.fetch_add(blockfetch_duration.count());
#endif

        if (s.ok()) {
          block = new Block(contents, DataBlock);
          if (options.fill_cache) {
            cache_handle = block_cache->Insert(key, block, block->size(),
                                               &DeleteCachedBlock);
          }
        }
      }
    } else {
      //      printf("NO table_cache found!!\n");
      s = ReadDataBlock(&table->rep->remote_table.lock()->remote_data_mrs,
                        options, handle, &contents, 0);
      if (s.ok()) {
        block = new Block(contents, DataBlock);
      }
    }
  }

  Iterator* iter;
  if (block != nullptr) {
    iter = block->NewIterator(table->rep->options.comparator);
    if (cache_handle == nullptr) {
      iter->RegisterCleanup(&DeleteBlock, block, nullptr);
    } else {
      // Realease the table_cache handle when we delete the block iterator
      iter->RegisterCleanup(&ReleaseBlock, block_cache, cache_handle);
    }
  } else {
    iter = NewErrorIterator(s);
  }
  iter->SeekToFirst();
  //  DEBUG_arg("First key after the block create %s", iter->key().ToString().c_str());
  return iter;
}
// Convert an index iterator value (i.e., an encoded BlockHandle)
// into an iterator over the contents of the corresponding block.
Slice Table::KVReader(void* arg, const ReadOptions& options,
                      const Slice& index_value) {
  Table* table = reinterpret_cast<Table*>(arg);
  // 依然复用 block_cache 作为 KV 的 data_cache
  Cache* data_cache = table->rep->options.block_cache;
  Cache::Handle* cache_handle = nullptr;

  BlockHandle handle;
  Slice input = index_value;
  Status s = handle.DecodeFrom(&input);
  // We intentionally allow extra stuff in index_value so that we
  // can add more features in the future.
  assert(s.ok());
  
  Slice result;

  if (data_cache != nullptr) {
    // 1. 构造唯一的 Cache Key
    char cache_key_buffer[16];
    EncodeFixed64(cache_key_buffer, table->rep->cache_id);
    EncodeFixed64(cache_key_buffer + 8, handle.offset());
    Slice key(cache_key_buffer, sizeof(cache_key_buffer));

    // 2. 查找 Cache
    cache_handle = data_cache->Lookup(key);

    if (cache_handle != nullptr) {
      // 【缓存命中】
      // 从 Cache 中取出 std::string*
      std::string* cached_val =
          reinterpret_cast<std::string*>(data_cache->Value(cache_handle));
      // 让 result 内部的指针指向 Cache 里的内存块
      result = Slice(*cached_val);
      
    } else {
      // 【缓存未命中】
      auto table_meta = table->rep->remote_table.lock();
      
      // 发起 RDMA 请求读取底层数据
      ReadKVPair(&table_meta->remote_data_mrs, options, handle,
                 &result, table_meta->shard_target_node_id);

      // 如果成功读取，且允许填入缓存
      if (options.fill_cache && result.size() > 0) {
        // 必须在堆上分配内存（Cache 机制要求）
        std::string* cache_val = new std::string(result.data(), result.size());

        // 插入 Cache，并绑定清理析构函数
        cache_handle = data_cache->Insert(
            key, cache_val, cache_val->capacity(),
            [](const Slice& /*k*/, void* value) {
              delete reinterpret_cast<std::string*>(value);
            });

        // 让 result 指向 Cache 中持久的内存块
        result = Slice(*cache_val);
      }
    }
  } else {
    // 【未开启 Cache 的兜底路径】
    auto table_meta = table->rep->remote_table.lock();
    ReadKVPair(&table_meta->remote_data_mrs, options, handle,
               &result, table_meta->shard_target_node_id);
  }
  if (cache_handle != nullptr) {
    data_cache->Release(cache_handle); 
  }

  return result;
}

Iterator* Table::NewIterator(const ReadOptions& options) const {
  auto table_meta = rep->remote_table.lock();
  if (table_meta->table_type == byte_addressable){
    // Follow the sorted index for every byte-addressable table.  Remote
    // physical chunks are not guaranteed to have the same order after
    // compaction/data reorganization, so a physical-address walk can move
    // backwards in key order.
    return new ByteAddressableRAIterator(
        rep->index_block->NewIterator(rep->options.comparator),
        &Table::KVReader, const_cast<Table*>(this), options, true);
  }else{
//    printf("BLock based table created, table number is %lu\n", table_meta->number);
    return NewTwoLevelIterator(
        rep->index_block->NewIterator(rep->options.comparator),
        &Table::BlockReader, const_cast<Table*>(this), options);
  }

}
//Iterator* Table::NewSEQIterator(const ReadOptions& options) const {
//
//}
Status Table::InternalGet(const ReadOptions& options, const Slice& k, void* arg,
                          void (*handle_result)(void*, const Slice&,
                                                const Slice&)) {
  Status s;
  
  // ---------------------------------------------------------
  // 1. Bloom Filter 检查阶段
  // ---------------------------------------------------------
  FullFilterBlockReader* filter = rep->filter;
  bool may_match = true;
  
  if (filter != nullptr) {
    may_match = filter->KeyMayMatch(ExtractUserKey(k));
  }

  if (!may_match) {
    return s; // 被 Filter 挡住，直接返回
  }

  // ---------------------------------------------------------
  // 2. Index Block 二分查找阶段
  // ---------------------------------------------------------
  Iterator* iiter = rep->index_block->NewIterator(rep->options.comparator);
  iiter->Seek(k);

  // ---------------------------------------------------------
  // 3. 远端数据抓取与 Cache 介入阶段 (存算分离 Byte Addressable)
  // ---------------------------------------------------------
  if (iiter->Valid()) {
    auto table_meta = rep->remote_table.lock(); 
    ParsedInternalKey parsed_key;
    Saver* saver_ = reinterpret_cast<Saver*>(arg);

    if (!table_meta) {
      delete iiter;
      return Status::Corruption(
          "byte-addressable table metadata expired during Get");
    }
    
    if (ParseInternalKey(iiter->key(), &parsed_key)) {
      if (saver_->ucmp->Compare(parsed_key.user_key, saver_->user_key) == 0) {
        
        // SaveValue expects a complete internal key, including its sequence
        // and value/deletion tag.
        if (parsed_key.type == kTypeDeletion) {
          (*handle_result)(arg, iiter->key(), Slice());
          delete iiter;
          return s;
        }

        Slice handle = iiter->value();
        BlockHandle bhandle;
        s = bhandle.DecodeFrom(&handle);
        if (!s.ok()) {
          delete iiter;
          return s;
        }
        Slice KV;
        
        // 🌟 Cache 拦截逻辑
        Cache* data_cache = rep->options.block_cache;
        Cache::Handle* cache_handle = nullptr;
        char cache_key_buffer[16];
        Slice key;

        if (data_cache != nullptr) {
          EncodeFixed64(cache_key_buffer, rep->cache_id);
          EncodeFixed64(cache_key_buffer + 8, bhandle.offset());
          key = Slice(cache_key_buffer, sizeof(cache_key_buffer));
          cache_handle = data_cache->Lookup(key);
        }

        if (cache_handle != nullptr) {
          // 命中 Cache
          std::string* cached_val =
              reinterpret_cast<std::string*>(data_cache->Value(cache_handle));
          KV = Slice(*cached_val);
          s = Status::OK();
        } else {
          // 未命中 Cache：发起远端 RDMA 读请求
          s = ReadKVPair(&table_meta->remote_data_mrs, options,
                         bhandle, &KV, table_meta->shard_target_node_id);

          // 读取成功且开启 fill_cache，将结果放入 Cache
          if (s.ok() && data_cache != nullptr && options.fill_cache &&
              KV.size() > 0) {
            std::string* cache_val = new std::string(KV.data(), KV.size());
            cache_handle = data_cache->Insert(
                key, cache_val, cache_val->capacity(),
                [](const Slice&, void* value) {
                  delete reinterpret_cast<std::string*>(value);
                });
            KV = Slice(*cache_val);
          }
        }
                         
        // A BACS record is encoded as fixed32(internal-key size),
        // fixed32(value size), internal key, then value.  SaveValue must
        // receive the full internal key and only the user value.
        if (s.ok()) {
          Slice encoded_record = KV;
          uint32_t stored_key_size = 0;
          uint32_t stored_value_size = 0;
          if (!GetFixed32(&encoded_record, &stored_key_size) ||
              !GetFixed32(&encoded_record, &stored_value_size) ||
              stored_key_size > encoded_record.size() ||
              stored_value_size != encoded_record.size() - stored_key_size) {
            s = Status::Corruption(
                "bad byte-addressable KV record length");
          } else {
            const Slice stored_internal_key(encoded_record.data(),
                                            stored_key_size);
            encoded_record.remove_prefix(stored_key_size);
            const Slice stored_value(encoded_record.data(),
                                     stored_value_size);
            if (stored_internal_key.compare(iiter->key()) != 0) {
              s = Status::Corruption(
                  "byte-addressable index/data key mismatch");
            } else {
              (*handle_result)(arg, stored_internal_key, stored_value);
            }
          }
        }
        
        // 🛡️ 完美的闭环：handle_result 已处理完数据，立刻释放 Handle 绝无内存泄漏。
        if (cache_handle != nullptr) {
          data_cache->Release(cache_handle);
        }
      }
    }
  }
  
  // ---------------------------------------------------------
  // 4. 迭代器清理阶段
  // ---------------------------------------------------------
  delete iiter;

  return s;
}
//void Table::GetKV(Iterator* iiter) {
//
//}
uint64_t Table::ApproximateOffsetOf(const Slice& key) const {
  Iterator* index_iter = rep->index_block->NewIterator(rep->options.comparator);
  index_iter->Seek(key);
  uint64_t result;
  if (index_iter->Valid()) {
    BlockHandle handle;
    Slice input = index_iter->value();
    Status s = handle.DecodeFrom(&input);
    if (s.ok()) {
      result = handle.offset();
    } else {
      // Strange: we can't decode the block handle in the index block.
      // We'll just return the offset of the metaindex block, which is
      // close to the whole file size for this case.
      result = rep->metaindex_handle.offset();
    }
  } else {
    // key is past the last key in the file.  Approximate the offset
    // by returning the offset of the metaindex block (which is
    // right near the end of the file).
    result = rep->metaindex_handle.offset();
  }
  delete index_iter;
  return result;
}


}  // namespace TimberSaw
