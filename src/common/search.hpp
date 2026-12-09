#pragma once
#include <string>
#include <vector>
#include <cstddef>

static inline std::vector<std::size_t> prefixFunction(const std::string& pattern){
    std::size_t size = pattern.size();
    std::vector<std::size_t> pf(size,0);

    for (std::size_t i=1; i<size; i++){
        std::size_t j = pf[i-1];
        while (j > 0 && pattern[i] != pattern[j]) {
            j = pf[j - 1];
        }
        if (pattern[i] == pattern[j]) j++;
        pf[i] = j;
    }
    return pf;
}

inline std::string searchSubstring(const std::string& text, const std::string& pattern){
    if (pattern.size() == 0 || pattern.size() > text.size()) return "-1";
    std::vector<std::size_t> pf = prefixFunction(pattern);
    std::string result;
    std::size_t j=0;
    
    for (std::size_t i=0; i<text.size(); i++){

        while (j > 0 && text[i] != pattern[j]) {
            j = pf[j - 1];
        }

        if (text[i] == pattern[j]) j++;

        if(j == pattern.size()) {
            if (!result.empty()) result+=";";
            result += std::to_string(i + 1 - pattern.size());
            j = pf[j-1];
        }
        
    }
    if (result.empty()) return "-1";
    return result;
}
