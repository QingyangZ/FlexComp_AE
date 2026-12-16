#ifndef TIMBERSAW_UPDATE_STATS_H_
#define TIMBERSAW_UPDATE_STATS_H_
#include <chrono>
#include <cstdlib>
#include <fstream>
#include <mutex>
#include <sstream>
#include <string>
namespace TimberSaw {
inline uint64_t UpdateWallMillis() {
 return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}
inline std::string UpdateProcessMemoryJSON() {
 std::ifstream f("/proc/self/status");std::string line;std::ostringstream out;out<<'{';bool first=true;
 while(std::getline(f,line)) {
  auto pos=line.find(':');if(pos==std::string::npos)continue;
  auto name=line.substr(0,pos);
  if(name!="VmRSS"&&name!="VmHWM")continue;
  if(!first)out<<',';first=false;
  out<<'"'<<name<<"_bytes\":"<<std::strtoull(line.c_str()+pos+1,nullptr,10)*1024ull;
 }
 out<<'}';return out.str();
}
class UpdateStats {
 public:
 static UpdateStats& Get(){static UpdateStats s;return s;}
 void Record(uint64_t node,const char* event,const std::string& payload) {
  if(!enabled_)return;
  std::lock_guard<std::mutex> lock(mutex_);
  if(!stream_)std::abort();
  stream_<<"{\"schema_version\":1,\"node_id\":"<<node
    <<",\"event_sequence\":"<<++sequence_<<",\"unix_ms\":"<<UpdateWallMillis()
    <<",\"event\":\""<<event<<"\",\"payload\":"<<payload<<"}\n";
  stream_.flush();if(!stream_)std::abort();
 }
 bool enabled()const{return enabled_;}
 private:
 UpdateStats(){const char* path=std::getenv("DLSM_UPDATE_STATS_FILE");enabled_=path&&*path;if(enabled_){stream_.open(path,std::ios::app);if(!stream_)std::abort();}}
 bool enabled_=false;uint64_t sequence_=0;std::ofstream stream_;std::mutex mutex_;
};
}
#endif
