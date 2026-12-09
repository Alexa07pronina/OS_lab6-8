#include "topology.hpp"
#include <stdexcept>
#include <utility>


int Topology::findParent(int id) const{
    if (root_id_ == -1) return -1;
    int current_id = root_id_;
    
    while (true){
        const NodeInfo& current = nodes_.at(current_id);
        if (id < current_id) {
            if (current.left == -1) return current_id;
            current_id = current.left;
        }
        else if (id > current_id) {
            if (current.right == -1) return current_id;
            current_id = current.right;
        }
        else throw std::logic_error("Already exists");        
    }
}

void Topology::insert(const NodeInfo& node){
    int id = node.id;
    if(contains(id)) throw std::logic_error("Already exists"); 
    if (id == -1) throw std::invalid_argument("ID cant be -1");
    
    if (root_id_ == -1) {
        nodes_.emplace(id, node);
        root_id_ = id; 
    }
    else {
        NodeInfo& parent = nodes_.at(node.parent);
        nodes_.emplace(id, node);
        if (parent.id > id) parent.left = id;
        else parent.right = id;
        
    }
      
}

const NodeInfo& Topology::getNode(int id) const{
    auto it = nodes_.find(id);
    if (it == nodes_.end()) throw std::out_of_range("Not found");
    return it->second;
}

void Topology::erase(int id){
    const NodeInfo& node = getNode(id);
    int replacement = node.left != -1 ? node.left : node.right;
    if (node.left != -1 && node.right != -1) {
        int next_id = node.right;
        while (nodes_.at(next_id).left != -1) next_id = nodes_.at(next_id).left;
        NodeInfo& next = nodes_.at(next_id);

        if (next.parent != id) {
            nodes_.at(next.parent).left = next.right;
            if (next.right != -1) nodes_.at(next.right).parent = next.parent;
            next.right = node.right;
            nodes_.at(node.right).parent = next_id;
        }
        next.left = node.left;
        nodes_.at(node.left).parent = next_id;
        replacement = next_id;
    }
    if (replacement != -1) nodes_.at(replacement).parent = node.parent;
    if (node.parent == -1) root_id_ = replacement;
    else {
        NodeInfo& parent = nodes_.at(node.parent);
        if (parent.left == id) parent.left = replacement;
        else parent.right = replacement;
    }
    nodes_.erase(id);
}

bool Topology::isDescendant(int id, int ancestor) const{
    while (id != -1) {
        if (id == ancestor) return true;
        id = getNode(id).parent;
    }
    return false;
}

void Topology::swap(Topology& other) noexcept{
    nodes_.swap(other.nodes_);
    std::swap(root_id_, other.root_id_);
}
