#pragma once
#include <sys/types.h>
#include <string>
#include <map>


struct NodeInfo{
    int id;
    pid_t pid;
    int parent = -1;
    int left = -1;
    int right = -1;
    std::string endpoint;
};

class Topology{
    std::map<int, NodeInfo> nodes_;
    int root_id_{-1};

    public:
    bool contains(int id) const {return nodes_.count(id) != 0;}
    int findParent(int id) const;
    void insert(const NodeInfo& node);
    const NodeInfo& getNode(int id) const;
    const std::map<int, NodeInfo>& getNodes() const noexcept {return nodes_;}
    int getRootId() const noexcept {return root_id_;}
    void erase(int id);
    bool isDescendant(int id, int ancestor) const;
    void swap(Topology& other) noexcept;
};


